use crate::gemini::list;
use anyhow::{Context, Result, ensure};
use chrono::{Datelike, SecondsFormat, TimeZone, Utc};
use chrono_tz::America::Los_Angeles;
use gcp_auth::{CustomServiceAccount, TokenProvider};
use reqwest::Client;
use serde_json::{Value, json};
use std::{env, path::Path, sync::Arc, time::Duration};

pub const FREE_SEARCH_QUERIES_PER_MONTH: i64 = 5_000;

const SEARCH_USAGE: &str =
    "generativelanguage.googleapis.com/quota/generate_content_search_request_usage/usage";

pub struct Monitor {
    provider: Arc<dyn TokenProvider>,
    billing_table: Option<String>,
    billing_account: Option<String>,
}
impl Monitor {
    pub async fn load() -> Result<Option<Self>> {
        let file = Path::new("/run/google/credentials.json");
        let provider: Arc<dyn TokenProvider> = if file.is_file() {
            Arc::new(
                CustomServiceAccount::from_file(file)
                    .context("Invalid Google reporting credential")?,
            )
        } else {
            let Ok(Ok(provider)) =
                tokio::time::timeout(Duration::from_secs(3), gcp_auth::provider()).await
            else {
                return Ok(None);
            };
            provider
        };
        let billing_table = env::var("GOOGLE_BILLING_TABLE")
            .ok()
            .filter(|s| !s.is_empty());
        if let Some(table) = &billing_table {
            ensure!(
                table.split('.').count() == 3
                    && table.split('.').all(|part| !part.is_empty()
                        && part
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')),
                "Expected project.dataset.table in GOOGLE_BILLING_TABLE"
            );
        }
        let billing_account = billing_table.as_deref().and_then(|table| {
            let table_name = table.split('.').nth(2)?;
            let id = table_name.strip_prefix("gcp_billing_export_v1_")?;
            let id = id.replace('_', "-");
            (!id.is_empty()).then_some(id)
        });
        Ok(Some(Self {
            provider,
            billing_table,
            billing_account,
        }))
    }

    pub fn has_billing(&self) -> bool {
        self.billing_table.is_some()
    }

    pub async fn billing_projects(&self, http: &Client) -> Result<Vec<String>> {
        let account = self
            .billing_account
            .as_deref()
            .context("Use a standard Cloud Billing export table name")?;
        let token = self
            .provider
            .token(&["https://www.googleapis.com/auth/cloud-platform"])
            .await?;
        let url =
            format!("https://cloudbilling.googleapis.com/v1/billingAccounts/{account}/projects");
        let mut cursor = String::new();
        let mut projects = Vec::new();
        loop {
            let mut request = http
                .get(&url)
                .bearer_auth(token.as_str())
                .query(&[("pageSize", "100")]);
            if !cursor.is_empty() {
                request = request.query(&[("pageToken", cursor.as_str())]);
            }
            let page: Value = request.send().await?.error_for_status()?.json().await?;
            projects.extend(
                list(&page["projectBillingInfo"])
                    .iter()
                    .filter_map(|item| item["projectId"].as_str())
                    .map(str::to_owned),
            );
            cursor = page["nextPageToken"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if cursor.is_empty() {
                break;
            }
        }
        Ok(projects)
    }

    async fn billing_currency(&self, http: &Client) -> Result<String> {
        let account = self
            .billing_account
            .as_deref()
            .context("Use a standard Cloud Billing export table name")?;
        let token = self
            .provider
            .token(&["https://www.googleapis.com/auth/cloud-platform"])
            .await?;
        let account: Value = http
            .get(format!(
                "https://cloudbilling.googleapis.com/v1/billingAccounts/{account}"
            ))
            .bearer_auth(token.as_str())
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(account["currencyCode"]
            .as_str()
            .context("Billing currency unavailable")?
            .to_owned())
    }

    pub async fn spending(
        &self,
        http: &Client,
        projects: &[String],
        month: bool,
    ) -> Result<Vec<Value>> {
        let table = self
            .billing_table
            .as_ref()
            .context("Billing export not configured")?;
        let job_project = table.split('.').next().unwrap();
        let token = self
            .provider
            .token(&["https://www.googleapis.com/auth/cloud-platform"])
            .await?;
        let period = if month {
            "AND usage_start_time >= TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), MONTH, 'America/Los_Angeles')"
        } else {
            ""
        };
        let query = format!(
            "SELECT project.id, currency, SUM(CAST(cost AS NUMERIC) + IFNULL((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(credits) c),0)) FROM `{table}` WHERE project.id IN UNNEST(@projects) {period} GROUP BY project.id, currency"
        );
        let project_values: Vec<_> = projects
            .iter()
            .map(|project| json!({"value":project}))
            .collect();
        let body = json!({"query":query,"useLegacySql":false,"parameterMode":"NAMED","timeoutMs":20000,
            "queryParameters":[{"name":"projects","parameterType":{"type":"ARRAY","arrayType":{"type":"STRING"}},"parameterValue":{"arrayValues":project_values}}]});
        let data: Value = http
            .post(format!(
                "https://bigquery.googleapis.com/bigquery/v2/projects/{job_project}/queries"
            ))
            .bearer_auth(token.as_str())
            .json(&body)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            data["jobComplete"] == true && data["pageToken"].is_null(),
            "Billing report pending"
        );
        let currency = self.billing_currency(http).await?;
        let mut totals = projects
            .iter()
            .map(|project| (project.clone(), 0_f64))
            .collect::<std::collections::BTreeMap<_, _>>();
        for row in list(&data["rows"]) {
            let cells = &row["f"];
            let project = cells[0]["v"].as_str().context("Missing billing project")?;
            let row_currency = cells[1]["v"].as_str().context("Missing billing currency")?;
            ensure!(
                row_currency == currency,
                "Billing project currency mismatch"
            );
            let amount = cells[2]["v"]
                .as_str()
                .context("Missing billed cost")?
                .parse::<f64>()?;
            *totals
                .get_mut(project)
                .context("Unexpected billing project")? += amount;
        }
        Ok(totals.into_iter().map(|(project, amount)| json!({"project":project,"spend":{"amount":amount,"currency":currency}})).collect())
    }

    pub async fn report(&self, http: &Client, project: &str) -> Value {
        self.read(http, project).await.unwrap_or_else(|error| {
            let reason = match error
                .downcast_ref::<reqwest::Error>()
                .and_then(|e| e.status())
            {
                Some(reqwest::StatusCode::FORBIDDEN) => {
                    "Check Monitoring Viewer access and the Cloud Monitoring API for this project"
                }
                _ => "Cloud Monitoring unavailable",
            };
            json!({"project":project,"daily":[],"quota_error":reason})
        })
    }

    pub fn window() -> (String, String, String) {
        let local = Utc::now().with_timezone(&Los_Angeles);
        let midnight = |day| {
            Los_Angeles
                .with_ymd_and_hms(local.year(), local.month(), day, 0, 0, 0)
                .single()
                .unwrap()
                .to_utc()
                .to_rfc3339_opts(SecondsFormat::Secs, true)
        };
        let now = local.to_utc().to_rfc3339_opts(SecondsFormat::Secs, true);
        (midnight(local.day()), midnight(1), now)
    }

    async fn series(
        &self,
        http: &Client,
        project: &str,
        metric: &str,
        resource: &str,
        selector: &str,
        interval: (&str, &str),
    ) -> Result<Vec<Value>> {
        let (since, now) = interval;
        let token = self
            .provider
            .token(&["https://www.googleapis.com/auth/monitoring.read"])
            .await
            .context("Monitoring authentication failed")?;
        let mut rows = Vec::new();
        let mut cursor = String::new();
        let filter = format!(
            "metric.type = \"{metric}\" AND resource.type = \"{resource}\" AND project = \"{project}\"{selector}"
        );
        let url = format!("https://monitoring.googleapis.com/v3/projects/{project}/timeSeries");
        loop {
            let mut req = http.get(&url).bearer_auth(token.as_str()).query(&[
                ("filter", filter.as_str()),
                ("interval.startTime", since),
                ("interval.endTime", now),
                ("pageSize", "100000"),
            ]);
            if !cursor.is_empty() {
                req = req.query(&[("pageToken", &cursor)]);
            }
            let body: Value = req.send().await?.error_for_status()?.json().await?;
            ensure!(
                list(&body["executionErrors"]).is_empty(),
                "Cloud Monitoring reported incomplete data"
            );
            for s in list(&body["timeSeries"]) {
                let points = list(&s["points"]);
                let read_number = |point: &Value| -> Result<i64> {
                    point
                        .pointer("/value/int64Value")
                        .and_then(Value::as_str)
                        .context("Missing quota value")?
                        .parse()
                        .context("Invalid quota value")
                };
                let n = if points.is_empty() {
                    None
                } else if metric.ends_with("/limit") {
                    Some(read_number(&points[0])?)
                } else {
                    Some(points.iter().try_fold(0_i64, |sum, point| {
                        sum.checked_add(read_number(point)?)
                            .context("Quota usage overflow")
                    })?)
                };
                rows.push(json!({"labels":s["metric"]["labels"],"resource":s["resource"]["labels"],"value":n,"latest_point":points.first().map(|p|&p["interval"]["endTime"])}));
            }
            cursor = body["nextPageToken"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if cursor.is_empty() {
                break;
            }
        }
        Ok(rows)
    }

    pub async fn monthly(
        &self,
        http: &Client,
        project: &str,
        start: &str,
        end: &str,
    ) -> Result<i64> {
        let rows = self.series(http, project, SEARCH_USAGE, "generativelanguage.googleapis.com/Location",
            r#" AND metric.labels.limit_name = "SearchRequestUsage" AND metric.labels.model = monitoring.regex.full_match("gemini-([3-9]|[1-9][0-9]+)([.-].*)?")"#, (start, end)).await?;
        rows.iter().try_fold(0_i64, |sum, row| {
            let value = row["value"]
                .as_i64()
                .filter(|v| *v >= 0)
                .context("Missing monthly usage")?;
            sum.checked_add(value).context("Monthly usage overflow")
        })
    }

    async fn read(&self, http: &Client, project: &str) -> Result<Value> {
        let (start, month_start, now) = Self::window();
        let series = |metric, resource, selector, since| {
            self.series(http, project, metric, resource, selector, (since, &now))
        };
        let model = "generativelanguage.googleapis.com/Location";
        let selector = " AND resource.labels.service = \"generativelanguage.googleapis.com\" AND metric.labels.quota_metric = \"generativelanguage.googleapis.com/search_grounding_request_per_project_per_day\"";
        let (by_model, by_project, monthly) = tokio::join!(
            async {
                tokio::try_join!(
                    series(SEARCH_USAGE, model, "", &start),
                    series(
                        "generativelanguage.googleapis.com/quota/generate_content_search_request_usage/limit",
                        model,
                        "",
                        &start
                    )
                )
            },
            async {
                tokio::try_join!(
                    series(
                        "serviceruntime.googleapis.com/quota/rate/net_usage",
                        "consumer_quota",
                        selector,
                        &start
                    ),
                    series(
                        "serviceruntime.googleapis.com/quota/limit",
                        "consumer_quota",
                        selector,
                        &start
                    )
                )
            },
            self.monthly(http, project, &month_start, &now)
        );
        // Either Google metric can be absent for a project. Keep the other report available.
        let ((usage, limits), (project_usage, project_limits)) = match (by_model, by_project) {
            (Err(e), Err(_)) if monthly.is_err() => return Err(e),
            (a, b) => (a.unwrap_or_default(), b.unwrap_or_default()),
        };
        let mut daily = daily_quota(&project_usage, &project_limits, true);
        daily.extend(daily_quota(&usage, &limits, false));
        let monthly_queries = monthly.ok();
        let monthly_balance = monthly_queries
            .filter(|&used| used >= 0)
            .map(|used| (FREE_SEARCH_QUERIES_PER_MONTH - used).max(0));
        Ok(
            json!({"source":"google_cloud_monitoring","project":project,"start":start,"end":now,"metric":"generate_content_search_request_usage","usage_series":usage,"limit_series":limits,"daily":daily,"monthly_search_queries":{"used":monthly_queries,"free_allowance":FREE_SEARCH_QUERIES_PER_MONTH,"free_remaining":monthly_balance,"start":month_start,"end":now}}),
        )
    }
}

fn daily_quota(usage: &[Value], limits: &[Value], project_wide: bool) -> Vec<Value> {
    let mut daily = Vec::new();
    for limit in limits {
        let labels = &limit["labels"];
        let name = labels["limit_name"]
            .as_str()
            .unwrap_or_default()
            .to_ascii_lowercase();
        if project_wide && name != "searchgroundingrequestsperprojectperday"
            || !(name.contains("day") || name.contains("daily"))
        {
            continue;
        }
        let Some(cap) = limit["value"].as_i64().filter(|n| *n >= -1) else {
            continue;
        };
        let used = usage
            .iter()
            .filter(|row| {
                row["resource"] == limit["resource"]
                    && labels.as_object().is_some_and(|dims| {
                        dims.iter().all(|(k, v)| {
                            // Service Runtime's usage series omits the limit name.
                            (project_wide && k == "limit_name") || row["labels"].get(k) == Some(v)
                        })
                    })
            })
            .filter_map(|row| row["value"].as_i64())
            .reduce(|a, b| a + b);
        if let Some(used) = used {
            let unlimited = cap == i64::MAX || cap == -1;
            let finite = (!unlimited).then_some(cap);
            daily.push(json!({"scope": if project_wide {"project"} else {"model"}, "resource":limit["resource"], "labels":labels,
                "used":used,"limit":finite,"remaining":finite.map(|n|(n-used).max(0)),"unlimited":unlimited}));
        }
    }
    daily
}
