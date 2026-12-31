const { defineConfig } = require("@playwright/test");

module.exports = defineConfig({
  testDir: "./web/e2e",
  timeout: 60_000,
  retries: 0,
  workers: 1,
  reporter: "line",
  use: {
    baseURL: process.env.SIGNALFORGE_E2E_URL || "http://127.0.0.1:8080",
    trace: "retain-on-failure"
  }
});
