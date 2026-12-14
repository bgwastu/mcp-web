const $ = (id) => document.getElementById(id);
const HOW = "To connect: open your MCP Web dashboard, sign in, then click this button.";

function show({ state, server, name }) {
  $("status").textContent = {
    connected: `Connected to ${server}`,
    connecting: `Connecting to ${server}…`,
    unauthorized: "The server refused the token. Sign in to the dashboard and connect again.",
    disconnected: server ? `Cannot reach ${server}. Retrying.` : "Not connected.",
  }[state];
  $("hint").textContent = server ? "" : HOW;
  $("disconnect").hidden = !server;
  if (name && document.activeElement !== $("name")) $("name").value = name;
}

// Runs inside the open dashboard tab.
function readDashboard() {
  if (!document.querySelector('meta[name="application-name"][content="MCP Web"]')) return null;
  return { server: location.origin, token: localStorage.getItem("mcp-web-token") };
}

$("connect").onclick = async () => {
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
    $("hint").textContent = error.message;
  }
};
$("disconnect").onclick = async () => show(await chrome.runtime.sendMessage({ type: "DISCONNECT" }));

const refresh = async () => show(await chrome.runtime.sendMessage({ type: "STATUS" }));
refresh();
setInterval(refresh, 1000);
