const { test, expect } = require("@playwright/test");

test("synthetic event flows through Kafka and Postgres into the live dashboard", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByRole("heading", { name: "SignalForge" })).toBeVisible();

  const event = page.locator('[data-event-id="e2e-event-001"]');
  await expect(event).toBeVisible({ timeout: 45_000 });
  await expect(event.getByTestId("event-id")).toHaveText("e2e-event-001");
  await expect(event.getByTestId("event-summary")).toHaveText(
    "GitHub PushEvent event in signalforge/e2e"
  );

  await expect(page.getByTestId("analytics-count")).toHaveText("PushEvent: 1", {
    timeout: 45_000,
  });
});
