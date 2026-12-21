const $ = (id) => document.getElementById(id);
const HOW = "Open the MCP Web dashboard in this tab and sign in before connecting.";
$("version").textContent = "v" + chrome.runtime.getManifest().version;
let edited = false;
$("name").oninput = () => edited = true;

function show({ state, server, name, captcha }) {
  $("status").textContent = {
    connected: `Connected to ${server}`,
    connecting: `Connecting to ${server}…`,
    unauthorized: "Browser removed or token expired. Sign in to the dashboard and connect again.",
    disconnected: server ? `Cannot reach ${server}. Retrying.` : "Not connected.",
  }[state];
  $("hint").textContent = server ? "" : HOW;
  $("captcha").hidden = !captcha;
  $("status").dataset.state = state;
  $("dashboard").hidden = !server;
  if (server) $("dashboard").href = server;
  $("connect").textContent = state === "connected" ? "Reconnect" : "Connect this browser";
  $("disconnect").hidden = !server;
  if (!edited && name && document.activeElement !== $("name")) $("name").value = name;
}

// Runs inside the open dashboard tab.
function readDashboard() {
  if (!document.querySelector('meta[name="application-name"][content="MCP Web"]')) return null;
  return { server: location.origin, token: localStorage.getItem("mcp-web-token") };
}

$("connect").onclick = async () => {
  $("error").textContent = "";
  try {
    const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
    const [{ result }] = await chrome.scripting.executeScript({ target: { tabId: tab.id }, func: readDashboard });
    if (!result?.token) throw new Error(HOW);
    const url = new URL(result.server);
    if (url.protocol !== "https:" && !["localhost", "127.0.0.1"].includes(url.hostname)) {
      throw new Error("The dashboard must use HTTPS.");
    }
    show(await chrome.runtime.sendMessage({ type: "CONNECT", ...result, name: $("name").value.trim() || "Laptop" }));
  } catch (error) {
    $("error").textContent = error.message;
  }
};
$("disconnect").onclick = async () => show(await chrome.runtime.sendMessage({ type: "DISCONNECT" }));
$("solve").onclick = async () => show(await chrome.runtime.sendMessage({ type: "SOLVE" }));

const refresh = async () => show(await chrome.runtime.sendMessage({ type: "STATUS" }));
refresh();
setInterval(refresh, 1000);
