import { afterEach, beforeEach, describe, expect, mock, test } from "bun:test";
import { QueryClient, QueryClientProvider, useMutation } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import {
  ApiError,
  type Destination,
  type DestinationChange,
  type DestinationOptions,
} from "@/api/client";
import { PaceField } from "@/pages/destinations/PaceField";
import { PaceSetting } from "@/pages/destinations/PaceSetting";
import { newDestination, type Draft } from "@/pages/destinations/wizard";

const options: DestinationOptions = {
  streaming: { creditsPerMonth: 730 },
  paces: [
    { intervalSeconds: 300, label: "Every 5 minutes", creditsPerMonth: 150 },
    { intervalSeconds: 900, label: "Every 15 minutes", creditsPerMonth: 50 },
  ],
  defaultIntervalSeconds: 900,
  maxTables: 200,
  maxNameLength: 40,
  egressAddresses: [],
};

const noEarlierVersions = /Snowflake keeps no earlier versions of a streaming table/;

/** What the console sent to change the destination, and how that ends. */
let sent: DestinationChange[] = [];
let refused = false;
let answered: Promise<unknown> = Promise.resolve();

beforeEach(() => {
  sent = [];
  refused = false;
  answered = Promise.resolve();
});
afterEach(cleanup);

const destination = (extra: Partial<Destination> = {}) =>
  ({
    name: "lake",
    mode: "Batch",
    intervalSeconds: 900,
    tables: [],
    ...extra,
  }) as unknown as Destination;

const pace = () => screen.getByRole("combobox", { name: "Tables catch up" });

function Setting({ destination, admin }: { destination: Destination; admin: boolean }) {
  const change = useMutation({
    mutationFn: async (change: DestinationChange) => {
      sent.push(change);
      await answered;
      return refused
        ? Promise.reject(
            new ApiError(409, { status: 409, title: "Changed", detail: "Look at it again." }),
          )
        : Promise.resolve(destination);
    },
  });
  return (
    <>
      <span id="pace">Tables catch up</span>
      <PaceSetting
        destination={destination}
        options={options}
        change={change}
        admin={admin}
        labelledBy="pace"
      />
    </>
  );
}

const setting = (d: Destination, admin = true) => (
  <QueryClientProvider client={new QueryClient()}>
    <Setting destination={d} admin={admin} />
  </QueryClientProvider>
);

function choose(name: string) {
  fireEvent.keyDown(pace(), { key: "Enter" });
  const option = screen.getByRole("option", { name });
  fireEvent.keyDown(option, { key: "Enter" });
}

describe("a destination's pace", () => {
  test("switches to streaming once told what Snowflake no longer keeps", async () => {
    render(setting(destination()));
    choose("Streaming");
    const dialog = screen.getByRole("dialog", { name: "Switch lake to streaming?" });
    expect(dialog.textContent).toMatch(noEarlierVersions);
    expect(dialog.textContent).toContain("About 730 credits a month");
    expect(sent).toEqual([]);
    fireEvent.click(within(dialog).getByRole("button", { name: "Switch to streaming" }));
    await waitFor(() => {
      expect(screen.queryByRole("dialog")).toBeNull();
    });
    expect(sent).toEqual([{ mode: "Streaming" }]);
  });

  test("does not press the dialog's button with the Enter that chose streaming", () => {
    render(setting(destination()));
    fireEvent.keyDown(pace(), { key: "Enter" });
    const unhandled = fireEvent.keyDown(screen.getByRole("option", { name: "Streaming" }), {
      key: "Enter",
    });
    expect(unhandled).toBe(false);
    expect(screen.getByRole("dialog")).toBeDefined();
  });

  test("stays in batch when streaming is cancelled", () => {
    render(setting(destination()));
    choose("Streaming");
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(sent).toEqual([]);
    expect(pace().textContent).toBe("Every 15 minutes");
  });

  test("switches back to batch without asking", async () => {
    render(setting(destination({ mode: "Streaming" })));
    expect(pace().textContent).toBe("Streaming");
    choose("Every 5 minutes");
    await waitFor(() => {
      expect(sent).toEqual([{ mode: "Batch", intervalSeconds: 300 }]);
    });
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  test("keeps showing what it has when a change fails, and why", async () => {
    refused = true;
    render(setting(destination()));
    choose("Every 5 minutes");
    expect((await screen.findByRole("alert")).textContent).toContain("Look at it again.");
    expect(pace().textContent).toBe("Every 15 minutes");
    cleanup();

    render(setting(destination()));
    choose("Streaming");
    const dialog = screen.getByRole("dialog");
    fireEvent.click(within(dialog).getByRole("button", { name: "Switch to streaming" }));
    expect((await within(dialog).findByRole("alert")).textContent).toContain("Look at it again.");
    fireEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    expect(pace().textContent).toBe("Every 15 minutes");
  });

  test("says a switch was refused even when the dialog was closed meanwhile", async () => {
    refused = true;
    const { promise, resolve } = Promise.withResolvers<undefined>();
    answered = promise;
    render(setting(destination()));
    choose("Streaming");
    fireEvent.click(screen.getByRole("button", { name: "Switch to streaming" }));
    await screen.findByRole("button", { name: "Switching" });
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    resolve(undefined);
    expect((await screen.findByRole("alert")).textContent).toContain("Look at it again.");
  });

  test("is told to members in words", () => {
    render(setting(destination({ mode: "Streaming" }), false));
    expect(screen.getByText("As their changes arrive")).toBeDefined();
    expect(screen.queryByRole("combobox")).toBeNull();
  });
});

describe("the wizard's choice", () => {
  test("says what Snowflake does not keep once streaming is chosen", () => {
    const onChange = mock((value: string) => value);
    const field = (value: string) => (
      <PaceField options={options} value={value} onChange={onChange} problem={null} />
    );
    const { rerender } = render(field("900"));
    expect(screen.getByRole("radio", { name: /^Every 15 minutes/ }).dataset.state).toBe("checked");
    expect(screen.queryByText(noEarlierVersions)).toBeNull();
    const choice = screen.getByRole("radio", {
      name: /^Streaming ?Changes land as they arrive\. About 730 credits a month for a source busy/,
    });
    fireEvent.click(choice);
    expect(onChange).toHaveBeenLastCalledWith("streaming");
    rerender(field("streaming"));
    expect(screen.getByText(noEarlierVersions)).toBeDefined();
  });

  test("goes with the destination it creates", () => {
    const draft: Draft = {
      name: "lake",
      source: "shop",
      account: " ACME-ANALYTICS ",
      database: "ANALYTICS",
      schema: "SHOP",
      warehouse: "WH",
      tables: [{ schema: "public", name: "orders" }],
      pace: "900",
    };
    expect(newDestination(draft, false)).toEqual({
      name: "lake",
      source: "shop",
      account: "ACME-ANALYTICS",
      database: "ANALYTICS",
      schema: "SHOP",
      warehouse: "WH",
      tables: [{ schema: "public", name: "orders" }],
      mode: "Batch",
      intervalSeconds: 900,
    });
    const topics = newDestination(
      { ...draft, tables: [{ schema: "", name: "payments" }], pace: "streaming" },
      true,
    );
    expect(topics).toMatchObject({ topics: ["payments"], mode: "Streaming" });
    expect(topics).not.toHaveProperty("intervalSeconds");
    expect(topics).not.toHaveProperty("tables");
  });
});
