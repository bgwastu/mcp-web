use crate::{db, gemini::list};
use anyhow::{Context, Result, ensure};
use chrono::{SecondsFormat, Utc};
use gcp_auth::{CustomServiceAccount, TokenProvider};
use reqwest::Client;
use serde_json::{Value, json};
use std::{env, path::Path, sync::Arc, time::Duration};

pub struct Monitor {
    provider: Arc<dyn TokenProvider>,
    billing_table: Option<String>,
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
        Ok(Some(Self {
            provider,
            billing_table,
        }))
    }

    async fn spend(&self, http: &Client, project: &str, month: bool) -> Result<Value> {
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
            "AND invoice.month=FORMAT_DATE('%Y%m',CURRENT_DATE('America/Los_Angeles'))"
        } else {
            ""
        };
        let query = format!(
            "SELECT currency, SUM(CAST(cost AS NUMERIC) + IFNULL((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(credits) c),0)) FROM `{table}` WHERE project.id=@project AND service.id='AEFD-7695-64FA' {period} GROUP BY currency"
        );
        let body = json!({"query":query,"useLegacySql":false,"parameterMode":"NAMED","timeoutMs":20000,
            "queryParameters":[{"name":"project","parameterType":{"type":"STRING"},"parameterValue":{"value":project}}]});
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
        ensure!(
            list(&data["rows"]).len() == 1,
            "No single billing currency reported for this period"
        );
        let cells = &data["rows"][0]["f"];
        let currency = cells[0]["v"].as_str().context("Missing billing currency")?;
        let amount = cells[1]["v"]
            .as_str()
            .context("Missing billed cost")?
            .parse::<f64>()?;
        Ok(json!({"amount":amount,"currency":currency}))
    }

    pub async fn report(&self, http: &Client, project: &str, month: bool) -> Value {
        let (quota, spend) =
            tokio::join!(self.read(http, project), self.spend(http, project, month));
        let mut data = quota.unwrap_or_else(
            |_| json!({"project":project,"daily":[],"quota_error":"Cloud Monitoring unavailable"}),
        );
        match spend {
            Ok(value) => data["spend"] = value,
            Err(_) => {
                data["billing_error"] = json!(if self.billing_table.is_none() {
                    "Billing export not configured"
                } else {
                    "Billing data unavailable for this project and period"
                })
            }
        }
        data
    }

    async fn read(&self, http: &Client, project: &str) -> Result<Value> {
        let token = self
            .provider
            .token(&["https://www.googleapis.com/auth/monitoring.read"])
            .await
            .context("Monitoring authentication failed")?;
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true);
        let start = db::start_of_day().to_rfc3339_opts(SecondsFormat::Secs, true);
        let series = |kind: &'static str| {
            let token = token.clone();
            let now = &now;
            let start = &start;
            async move {
                let mut rows = Vec::new();
                let mut cursor = String::new();
                let filter = format!(
                    "metric.type = \"generativelanguage.googleapis.com/quota/generate_content_search_request_usage/{kind}\" AND resource.type = \"generativelanguage.googleapis.com/Location\" AND project = \"{project}\""
                );
                let url =
                    format!("https://monitoring.googleapis.com/v3/projects/{project}/timeSeries");
                loop {
                    let mut req = http.get(&url).bearer_auth(token.as_str()).query(&[
                        ("filter", filter.as_str()),
                        ("interval.startTime", start),
                        ("interval.endTime", now),
                        ("pageSize", "100000"),
                    ]);
                    if !cursor.is_empty() {
                        req = req.query(&[("pageToken", &cursor)]);
                    }
                    let resp = req.send().await?;
                    ensure!(
                        resp.status().is_success(),
                        "Cloud Monitoring returned HTTP {}",
                        resp.status()
                    );
                    let body: Value = resp.json().await?;
                    ensure!(
                        list(&body["executionErrors"]).is_empty(),
                        "Cloud Monitoring reported incomplete data"
                    );
                    for s in list(&body["timeSeries"]) {
                        let points = list(&s["points"]);
                        let values = points.iter().filter_map(|p| {
                            p.pointer("/value/int64Value")?
                                .as_str()?
                                .parse::<i64>()
                                .ok()
                        });
                        let n = if kind == "usage" {
                            values.reduce(|a, b| a + b)
                        } else {
                            values.into_iter().next()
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
                Ok::<_, anyhow::Error>(rows)
            }
        };
        let (usage, limits) = tokio::try_join!(series("usage"), series("limit"))?;
        let mut daily = Vec::new();
        for limit in &limits {
            let labels = &limit["labels"];
            let name = labels["limit_name"]
                .as_str()
                .unwrap_or_default()
                .to_ascii_lowercase();
            if !(name.contains("day") || name.contains("daily")) {
                continue;
            }
            let Some(max) = limit["value"].as_i64().filter(|n| *n >= 0) else {
                continue;
            };
            let used = usage
                .iter()
                .filter(|row| {
                    row["resource"] == limit["resource"]
                        && labels.as_object().is_some_and(|dims| {
                            dims.iter().all(|(k, v)| row["labels"].get(k) == Some(v))
                        })
                })
                .filter_map(|row| row["value"].as_i64())
                .reduce(|a, b| a + b);
            if let Some(used) = used {
                daily.push(json!({"labels":labels,"resource":limit["resource"],"limit":max,"used":used,"remaining":(max-used).max(0)}));
            }
        }
        Ok(
            json!({"source":"google_cloud_monitoring","project":project,"start":start,"end":now,"metric":"generate_content_search_request_usage","usage_series":usage,"limit_series":limits,"daily":daily}),
        )
    }
}
