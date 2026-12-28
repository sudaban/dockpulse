const summary = document.getElementById("summary");

async function showSummary() {
  const response = await fetch("/api/containers");
  if (!response.ok) {
    throw new Error(`/api/containers returned ${response.status}`);
  }
  const containers = (await response.json()).filter(({ state }) => state !== "removed");
  const running = containers.filter(({ state }) => state === "running");
  summary.textContent = `${running.length} of ${containers.length} running`;
}

showSummary().catch((error) => {
  console.error(error);
  summary.textContent = "Can't reach dockpulse";
});
