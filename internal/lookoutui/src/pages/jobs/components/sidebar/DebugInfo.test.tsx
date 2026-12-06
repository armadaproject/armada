import { render, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { SnackbarProvider } from "notistack"

import { JobRunDebugMessage, PodDebugInfo, PodDebugInfoToJSON } from "../../../../openapi/lookout"

import { DebugInfo } from "./DebugInfo"

// Stands in for the user's timestamp settings, so that the output does not depend on the locale or time zone
const formatIsoTimestamp = (isoTimestamp: string | undefined) => (isoTimestamp ? `at ${isoTimestamp}` : "")

const debugInfo: PodDebugInfo = {
  schemaVersion: 1,
  trigger: "podFailed",
  pod: {
    phase: "Pending",
    containers: [{ name: "alpine", state: "waiting", reason: "ContainerCreating" }],
    events: [
      {
        type: "Normal",
        reason: "Scheduled",
        from: "bin-packing",
        message: "Successfully assigned ns/pod-0 to node-1",
        timestamp: "2026-11-03T18:59:34Z",
      },
      {
        type: "Warning",
        reason: "FailedMount",
        from: "kubelet",
        message: 'MountVolume.SetUp failed for volume "ca-bundle"',
        timestamp: "2026-11-03T18:59:35Z",
      },
    ],
  },
  node: {
    name: "node-1",
    _exists: true,
    ready: "True",
    conditions: [{ type: "DiskPressure", status: "False", reason: "KubeletHasNoDiskPressure" }],
    events: [
      {
        type: "Normal",
        reason: "NodeReady",
        from: "kubelet",
        message: "node is ready",
        timestamp: "2026-11-03T18:00:00Z",
      },
    ],
  },
}

// What the API stores and sends back as errorString. It has a field that the schema above does not know about,
// as if the executor were newer than this UI.
const storedJson = JSON.stringify({ ...PodDebugInfoToJSON(debugInfo), futureField: 7 })

const debugMessage: JobRunDebugMessage = { errorString: storedJson, debugInfo }

const renderDebugInfo = (message: JobRunDebugMessage) =>
  render(
    <SnackbarProvider>
      <DebugInfo debugMessage={message} formatIsoTimestamp={formatIsoTimestamp} />
    </SnackbarProvider>,
  )

// The code block splits each line into highlighted token spans, so match on the whole line.
const hasLine = (line: string) => (_: string, element: Element | null) =>
  element?.tagName === "DIV" && element.textContent === line

describe("DebugInfo", () => {
  it("shows pod events in a table without needing to expand anything", () => {
    const { getByRole } = renderDebugInfo(debugMessage)

    const table = getByRole("table", { name: "Pod events" })
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((header) => header.textContent),
    ).toEqual(["Type", "Reason", "Time", "From", "Message"])

    const scheduled = within(table).getByRole("row", { name: /Scheduled/ })
    expect(
      within(scheduled)
        .getAllByRole("cell")
        .map((cell) => cell.textContent),
    ).toEqual([
      "Normal",
      "Scheduled",
      "at 2026-11-03T18:59:34Z",
      "bin-packing",
      "Successfully assigned ns/pod-0 to node-1",
    ])
    within(table).getByRole("row", { name: /FailedMount.*at 2026-11-03T18:59:35Z.*kubelet.*ca-bundle/ })
  })

  it("summarises the cause above the events", () => {
    const { getByRole } = renderDebugInfo(debugMessage)

    const summary = getByRole("group", { name: "Debug summary" })
    within(summary).getByText("podFailed")
    within(summary).getByText("Pending")
    within(summary).getByText("alpine waiting (ContainerCreating)")
    expect(within(summary).queryByText("Warnings:")).toBeNull()
  })

  it("keeps the pod, containers and node sections collapsed until opened", async () => {
    const { getByRole, queryByText, findByText } = renderDebugInfo(debugMessage)

    expect(queryByText("ContainerCreating")).toBeNull()
    await userEvent.click(getByRole("button", { name: "Containers" }))
    expect(await findByText("ContainerCreating")).toBeInTheDocument()

    expect(queryByText("node is ready")).toBeNull()
    await userEvent.click(getByRole("button", { name: "Node" }))
    expect(await findByText("node is ready")).toBeInTheDocument()
    expect(await findByText("DiskPressure")).toBeInTheDocument()
    within(getByRole("row", { name: /Exists/ })).getByText("true")
  })

  it("shows how long a container ran in the same units as the run's own runtime", async () => {
    const { getByRole, findByRole } = renderDebugInfo({
      errorString: "{}",
      debugInfo: {
        schemaVersion: 1,
        trigger: "podFailed",
        pod: { containers: [{ name: "main", state: "terminated", exitCode: 137, runSeconds: 93600 }] },
      },
    })

    await userEvent.click(getByRole("button", { name: "Containers" }))

    within(await findByRole("row", { name: /main/ })).getByText("1d 2h 0m 0s")
  })

  it("shows how a pod stopped after a stop request", async () => {
    const { getByRole, findByRole } = renderDebugInfo({
      errorString: "{}",
      debugInfo: {
        schemaVersion: 1,
        trigger: "stopRequested",
        pod: {
          gracePeriodSeconds: 30,
          shutdownSeconds: 12,
          containers: [
            {
              name: "main",
              state: "terminated",
              exitCode: 143,
              runSeconds: 70,
              finishedAt: "2026-11-03T20:07:12Z",
              message: "shut down cleanly",
            },
          ],
        },
      },
    })

    within(getByRole("group", { name: "Debug summary" })).getByText("stopRequested")

    await userEvent.click(getByRole("button", { name: "Pod" }))
    within(await findByRole("row", { name: /Grace period/ })).getByText("30s")
    within(getByRole("row", { name: /Shutdown duration/ })).getByText("12s")

    await userEvent.click(getByRole("button", { name: "Containers" }))
    const table = await findByRole("table", { name: "Containers" })
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((header) => header.textContent),
    ).toEqual(["Name", "State", "Exit code", "Run time", "Finished at", "Reason", "Message"])
    expect(
      within(within(table).getByRole("row", { name: /main/ }))
        .getAllByRole("cell")
        .map((cell) => cell.textContent),
    ).toEqual(["main", "terminated", "143", "1m 10s", "at 2026-11-03T20:07:12Z", "", "shut down cleanly"])
  })

  it("links node annotations whose values are URLs, as job annotations are", async () => {
    const { getByRole, findByRole } = renderDebugInfo({
      errorString: "{}",
      debugInfo: {
        schemaVersion: 1,
        trigger: "podFailed",
        pod: {},
        node: {
          name: "node-1",
          annotations: { "example.com/dashboard": "https://example.com/nodes/node-1" },
          labels: { "example.com/url-label": "https://example.com/labels-are-not-linked" },
        },
      },
    })

    await userEvent.click(getByRole("button", { name: "Node" }))

    const link = await findByRole("link", { name: "https://example.com/nodes/node-1" })
    expect(link).toHaveAttribute("href", "https://example.com/nodes/node-1")
    expect(() => getByRole("link", { name: "https://example.com/labels-are-not-linked" })).toThrow()
  })

  describe("raw JSON", () => {
    it("shows the stored message as it was captured, including fields this UI does not know about", async () => {
      const { getByRole, findByText } = renderDebugInfo(debugMessage)

      await userEvent.click(getByRole("button", { name: "Raw JSON" }))

      expect(await findByText(hasLine('  "schemaVersion": 1,'))).toBeInTheDocument()
      expect(await findByText(hasLine('  "futureField": 7'))).toBeInTheDocument()
      // The wire name of the field, not the name the generated TypeScript model gives it
      expect(await findByText(hasLine('    "exists": true,'))).toBeInTheDocument()
    })

    it("copies the stored JSON to the clipboard", async () => {
      const user = userEvent.setup()
      const { getByRole } = renderDebugInfo(debugMessage)

      await user.click(getByRole("button", { name: "copy" }))

      expect(await navigator.clipboard.readText()).toEqual(JSON.stringify(JSON.parse(storedJson), undefined, 2))
    })

    it("falls back to the stored text when it cannot be formatted", async () => {
      const { getByRole, findByText } = renderDebugInfo({ errorString: "not json at all", debugInfo })

      await userEvent.click(getByRole("button", { name: "Raw JSON" }))

      expect(await findByText("not json at all")).toBeInTheDocument()
    })
  })

  it("shows JSON it cannot structure as indented JSON, not as one long line", async () => {
    // e.g. the executor moved to a newer schema version before Lookout was upgraded
    const { findByText } = renderDebugInfo({ errorString: '{"schemaVersion":2,"newShape":{"a":1}}' })

    expect(await findByText(hasLine('  "schemaVersion": 2,'))).toBeInTheDocument()
    expect(await findByText(hasLine('    "a": 1'))).toBeInTheDocument()
  })

  it("shows the message as text when the API returned no structured debug info", () => {
    const { getByText, queryByRole } = renderDebugInfo({ errorString: "legacy debug message" })

    getByText("legacy debug message")
    expect(queryByRole("table")).toBeNull()
    expect(queryByRole("group", { name: "Debug summary" })).toBeNull()
  })
})
