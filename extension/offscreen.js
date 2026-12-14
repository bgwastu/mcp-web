// One hidden iframe per job, so no tab or window is shown.
const frames = new Map();

chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
  if (message?.target !== "offscreen") return;
  frames.get(message.key)?.remove();
  frames.delete(message.key);
  if (message.type === "OPEN_FRAME") {
    const frame = document.createElement("iframe");
    frame.style.width = "1280px";
    frame.style.height = "2000px";
    frame.name = `mcp-${message.key}`;
    frame.src = message.url;
    document.body.append(frame);
    frames.set(message.key, frame);
  }
  sendResponse({ ok: true });
});
