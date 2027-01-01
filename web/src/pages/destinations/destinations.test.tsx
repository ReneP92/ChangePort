import { afterEach, describe, expect, mock, test } from "bun:test";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import type {
  Destination,
  DestinationChecks,
  DestinationTable,
  DestinationTableStatus,
  TableRef,
  TableRowCheck,
} from "@/api/client";
import { Dialog, DialogContent } from "@/components/ui/dialog";
import { DestinationBadge } from "@/pages/destinations/DestinationBadge";
import { TableRow } from "@/pages/destinations/DestinationPage";
import { DestinationTablePicker } from "@/pages/destinations/DestinationTablePicker";
import { SkipMessageForm } from "@/pages/destinations/SkipMessageDialog";
import { resyncNote, settingUp } from "@/pages/destinations/progress";
import {
  initialStep,
  setupStep,
  startStep,
  verifyStep,
  wizardSteps,
} from "@/pages/destinations/wizard";

afterEach(cleanup);

const table = (name: string, extra: Partial<DestinationTable> = {}): DestinationTable => ({
  schema: "public",
  name,
  warehouseTable: name.toUpperCase(),
  available: true,
  ...extra,
});

describe("DestinationTablePicker", () => {
  const tables = [
    table("orders"),
    table("events", { available: false, reason: "The source copies it again; wait for it." }),
    table("users", { sharesWarehouseTableWith: ["auth.users"] }),
    table("users", {
      schema: "auth",
      warehouseTable: "USERS",
      sharesWarehouseTableWith: ["public.users"],
    }),
  ];

  test("says where each table lands, and why one cannot be chosen", () => {
    render(
      <DestinationTablePicker tables={tables} selected={[]} onChange={() => undefined} max={200} />,
    );
    const orders = screen.getByRole("checkbox", { name: /public\.orders/ });
    expect(orders.hasAttribute("disabled")).toBe(false);
    expect(orders.closest("li")?.textContent).toContain("Lands in ORDERS");
    expect(screen.getByRole("checkbox", { name: /public\.events/ }).hasAttribute("disabled")).toBe(
      true,
    );
    expect(screen.getByText("The source copies it again; wait for it.")).toBeDefined();
    expect(screen.getByRole("status").textContent).toBe("No table chosen yet.");
  });

  test("lets one of the tables that land in the same warehouse table be chosen", () => {
    render(
      <DestinationTablePicker
        tables={tables}
        selected={[{ schema: "public", name: "users" }]}
        onChange={() => undefined}
        max={200}
      />,
    );
    const auth = screen.getByRole("checkbox", { name: /auth\.users/ });
    expect(auth.hasAttribute("disabled")).toBe(true);
    expect(auth.closest("li")?.textContent).toContain(
      "It would land in USERS too, as public.users does, which is chosen.",
    );
  });

  test("chooses every table it can, up to the most a destination delivers", () => {
    const onChange = mock((chosen: TableRef[]) => chosen.length);
    const { rerender } = render(
      <DestinationTablePicker tables={tables} selected={[]} onChange={onChange} max={200} />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Choose all" }));
    expect(onChange).toHaveBeenLastCalledWith([
      { schema: "public", name: "orders" },
      { schema: "public", name: "users" },
    ]);
    rerender(<DestinationTablePicker tables={tables} selected={[]} onChange={onChange} max={1} />);
    fireEvent.click(screen.getByRole("button", { name: "Choose all" }));
    expect(onChange).toHaveBeenLastCalledWith([{ schema: "public", name: "orders" }]);
    rerender(
      <DestinationTablePicker
        tables={tables}
        selected={[{ schema: "public", name: "orders" }]}
        onChange={onChange}
        max={1}
      />,
    );
    expect(screen.queryByRole("button", { name: "Choose all" })).toBeNull();
    expect(screen.getByRole("status").textContent).toContain(
      "A destination delivers at most 1 tables.",
    );
  });

  test("filters many tables, and chooses the ones shown", () => {
    const many = Array.from({ length: 10 }, (_, i) => table(`t${String(i)}`));
    const onChange = mock((chosen: TableRef[]) => chosen.length);
    render(<DestinationTablePicker tables={many} selected={[]} onChange={onChange} max={200} />);
    fireEvent.change(screen.getByLabelText("Filter tables"), { target: { value: "T7" } });
    const list = screen.getByRole("list", { name: "Tables" });
    expect(within(list).getAllByRole("checkbox")).toHaveLength(1);
    fireEvent.click(screen.getByRole("button", { name: "Choose all shown" }));
    expect(onChange).toHaveBeenLastCalledWith([{ schema: "public", name: "t7" }]);
  });
});

const now = Date.parse("2026-11-30T10:00:00Z");

const status = (
  name: string,
  extra: Partial<DestinationTableStatus> = {},
): DestinationTableStatus => ({
  schema: "public",
  name,
  warehouseTable: name.toUpperCase(),
  state: "Merging",
  rowsMerged: 1200,
  resyncable: true,
  checkable: true,
  skippable: false,
  ...extra,
});

const destination: Destination = {
  name: "analytics",
  id: "w4r3h5",
  source: "shop",
  sourceKind: "postgres",
  account: "ACME-ANALYTICS",
  database: "ANALYTICS",
  schema: "SHOP",
  warehouse: "CHANGEPORT_WH",
  user: "CHANGEPORT_ANALYTICS_W4R3H5",
  role: "CHANGEPORT_ANALYTICS_W4R3H5",
  tables: [],
  deletes: "Mark",
  mode: "Batch",
  intervalSeconds: 900,
  state: "Running",
  phase: "Merging",
  ready: true,
  reason: "Merging",
  message: "The changes of 2 tables merge every 15 minutes.",
  checking: false,
  createdAt: "2026-11-29T09:00:00Z",
};

describe("DestinationBadge", () => {
  test("names each phase in words, and what a pending destination waits for", () => {
    const badge = (extra: Partial<Destination>) => {
      const { container } = render(<DestinationBadge destination={{ ...destination, ...extra }} />);
      const text = container.textContent;
      cleanup();
      return text;
    };
    expect(badge({})).toBe("Merging");
    expect(badge({ phase: "Loading" })).toBe("Loading first rows");
    expect(badge({ phase: "Stopped", state: "Stopped" })).toBe("Paused");
    expect(badge({ phase: "Failed" })).toBe("Failed");
    expect(badge({ phase: "Pending", reason: "NotChecked" })).toBe("Setting up");
    expect(
      badge({
        phase: "Pending",
        reason: "NotChecked",
        tables: [status("orders", { rowsMerged: 5 })],
      }),
    ).toBe("Checks failing");
    expect(badge({ phase: "Pending", reason: "WaitingForSource" })).toBe("Waiting for the source");
    expect(badge({ phase: "Pending", reason: "Starting" })).toBe("Starting");
    expect(badge({ deleting: true })).toBe("Being deleted");
  });

  test("tells a destination still being set up", () => {
    expect(settingUp({ ...destination, phase: "Pending", reason: "NotChecked" })).toBe(true);
    expect(settingUp({ ...destination, phase: "Pending", reason: "Starting" })).toBe(false);
    // One that landed rows before its checks failed, as after a change.
    expect(
      settingUp({
        ...destination,
        phase: "Pending",
        reason: "NotChecked",
        tables: [status("orders", { rowsMerged: 5 })],
      }),
    ).toBe(false);
  });
});

describe("TableRow", () => {
  const row = (t: DestinationTableStatus) =>
    render(
      <ul>
        <TableRow table={t} now={now} />
      </ul>,
    );

  test("shows a table's rows merged, latest change and whether it has everything", () => {
    row(
      status("orders", {
        rowsMerged: 1234567,
        latestChangeAt: "2026-11-30T09:50:00Z",
        delivery: {
          state: "Waiting",
          waiting: 240,
          oldestSeconds: 240,
          nextCatchUpAt: "2026-11-30T10:06:00Z",
        },
      }),
    );
    const item = screen.getByRole("listitem", { name: "public.orders" });
    expect(item.textContent).toContain("public.orders → ORDERS");
    expect(item.textContent).toContain("Rows merged1,234,567");
    expect(item.textContent).toContain("Latest change10 minutes ago");
    expect(item.textContent).toContain(
      "StatusAbout 240 changes waiting, oldest 4 minutesNext catch-up in 6 minutes",
    );
  });

  test("says a starting table has not caught up yet", () => {
    row(status("events", { state: "Loading", rowsMerged: 0, delivery: { state: "Starting" } }));
    const item = screen.getByRole("listitem", { name: "public.events" });
    expect(item.textContent).toContain("Loading first rows");
    expect(item.textContent).toContain("StatusNot caught up yet");
  });

  test("says what to do about a table a schema change stopped", () => {
    row(
      status("customers", {
        state: "Stopped",
        message:
          "Its column AMOUNT is NUMBER(10,2) in the warehouse table and now TEXT in the source table, which Snowflake cannot change in place: resync the table.",
      }),
    );
    const item = screen.getByRole("listitem", { name: "public.customers" });
    expect(within(item).getByText("Stopped")).toBeDefined();
    expect(item.textContent).toContain("which Snowflake cannot change in place: resync the table.");
    expect(item.textContent).toContain("Until then, the warehouse table keeps the rows it has.");
    expect(item.textContent).toContain("Status–");
  });

  test("says a refused table waits for its problem to be put right", () => {
    row(
      status("legacy", {
        state: "Refused",
        message: "The source shop no longer syncs it.",
      }),
    );
    const item = screen.getByRole("listitem", { name: "public.legacy" });
    expect(item.textContent).toContain("The source shop no longer syncs it.");
    expect(item.textContent).toContain(
      "Changeport delivers the table once what the message says is put right.",
    );
  });

  test("shows how far a resync is, offering members no way to start one", () => {
    row(
      status("orders", {
        state: "Stopped",
        message: "Its column AMOUNT changed type: resync the table.",
        resync: {
          state: "Failed",
          automatic: false,
          message: "The source could not copy the table again: it has no primary key.",
        },
      }),
    );
    const item = screen.getByRole("listitem", { name: "public.orders" });
    expect(item.textContent).toContain(
      "The resync failed. The source could not copy the table again: it has no primary key.",
    );
    expect(item.textContent).toContain("resyncing again starts over.");
    expect(within(item).queryByRole("button")).toBeNull();
  });
});

describe("a table's row counts", () => {
  const differs: TableRowCheck = {
    result: "Differs",
    postgresRows: 1_204_311,
    snowflakeRows: 1_204_241,
    differenceRows: -70,
    checkedAt: "2026-11-30T03:10:00Z",
    ranges: [
      { after: "1200000", postgresRows: 4311, snowflakeRows: 4251 },
      { to: "12000", postgresRows: 12000, snowflakeRows: 11990 },
    ],
    savedTable: "_CHANGEPORT_COUNTED_7BFAB6C61F77",
    savedUntil: "2026-12-14T03:10:00Z",
  };
  const item = () => screen.getByRole("listitem", { name: "public.orders" });
  const row = (rowCheck?: TableRowCheck) => {
    render(
      <ul>
        <TableRow table={status("orders", rowCheck ? { rowCheck } : {})} now={now} />
      </ul>,
    );
  };

  test("that match have nothing to open", () => {
    row({ result: "Match", postgresRows: 5, snowflakeRows: 5, checkedAt: differs.checkedAt ?? "" });
    expect(item().textContent).toContain("Row counts5 rows in both");
    expect(within(item()).queryByRole("button")).toBeNull();
  });

  test("are not shown for a topic, which has no database to compare with", () => {
    row();
    expect(item().textContent).not.toContain("Row counts");
  });

  test("that differ open to where, and to the saved copy", () => {
    row(differs);
    expect(item().textContent).toContain("70 rows missing in Snowflake");
    expect(within(item()).queryByRole("button", { name: "Resync table" })).toBeNull();
    expect(item().textContent).not.toContain("Where the counts differ");
    fireEvent.click(within(item()).getByRole("button", { name: "What differs" }));
    const ranges = within(
      screen.getByRole("list", { name: "Where the counts differ, by primary key" }),
    ).getAllByRole("listitem");
    expect(ranges.map((range) => range.textContent)).toEqual([
      "after 12000004,311 in Postgres, 4,251 in Snowflake",
      "up to 1200012,000 in Postgres, 11,990 in Snowflake",
    ]);
    expect(item().textContent).toContain("1,204,241 rows, without those marked deleted");
    expect(item().textContent).toContain("is _CHANGEPORT_COUNTED_7BFAB6C61F77, in the same schema");
  });

  test("that differ say so without ranges or a copy", () => {
    row({ result: "Differs", postgresRows: 2, snowflakeRows: 1, differenceRows: -1 });
    fireEvent.click(within(item()).getByRole("button", { name: "What differs" }));
    expect(item().textContent).not.toContain("Where the counts differ");
    expect(item().textContent).toContain("Changeport can't say where");
    expect(item().textContent).toContain("There is no copy of the warehouse table");
  });
});

describe("a custom source's topic", () => {
  const stopped = status("orders.v2", {
    schema: "",
    warehouseTable: "ORDERS_V2",
    state: "Stopped",
    message:
      "The message at partition 1, offset 7 has a key that is not Avro in Confluent's wire format.",
    stoppedAt: { partition: 1, offset: 7 },
    skippable: true,
    resyncable: false,
    checkable: false,
  });

  test("is named as its topic, which lands in a table of its name", () => {
    render(
      <ul>
        <TableRow
          table={status("orders.v2", { schema: "", warehouseTable: "ORDERS_V2" })}
          now={now}
        />
      </ul>,
    );
    expect(screen.getByRole("listitem", { name: "orders.v2" }).textContent).toContain(
      "orders.v2 → ORDERS_V2",
    );
  });

  test("stopped at a message, tells members an admin can skip it", () => {
    render(
      <ul>
        <TableRow table={stopped} now={now} />
      </ul>,
    );
    const item = screen.getByRole("listitem", { name: "orders.v2" });
    expect(item.textContent).toContain("has a key that is not Avro");
    expect(item.textContent).toContain("An admin of your organization can skip it.");
    expect(within(item).queryByRole("button")).toBeNull();
  });

  test("stopped at a message, offers admins its skip", () => {
    render(
      <ul>
        <TableRow table={stopped} now={now} destination="lake" admin />
      </ul>,
    );
    const item = screen.getByRole("listitem", { name: "orders.v2" });
    expect(item.textContent).not.toContain("An admin of your organization");
    expect(within(item).getByRole("button", { name: "Skip this message" })).toBeDefined();
  });

  test("skipped, says first that the message never lands", () => {
    const onSkip = mock(() => undefined);
    render(
      <Dialog open>
        <DialogContent>
          <SkipMessageForm
            table={stopped}
            at={{ partition: 1, offset: 7 }}
            pending={false}
            error={null}
            onSkip={onSkip}
          />
        </DialogContent>
      </Dialog>,
    );
    const dialog = screen.getByRole("dialog", { name: "Skip this message?" });
    expect(dialog.textContent).toContain("Partition 1, offset 7 of topic orders.v2.");
    expect(dialog.textContent).toContain("The message never lands, now or in a resync");
    fireEvent.click(within(dialog).getByRole("button", { name: "Skip message" }));
    expect(onSkip).toHaveBeenCalledTimes(1);
  });

  test("stopped once the destination keeps no more skips, says so, even to an admin", () => {
    render(
      <ul>
        <TableRow table={{ ...stopped, skippable: false }} now={now} destination="lake" admin />
      </ul>,
    );
    const item = screen.getByRole("listitem", { name: "orders.v2" });
    expect(screen.queryByRole("button", { name: "Skip this message" })).toBeNull();
    expect(item.textContent).not.toContain("An admin of your organization");
    expect(item.textContent).toContain(
      "The destination has skipped as many messages as it keeps, so it skips no more",
    );
  });

  test("whose resync's copy waits at a message, offers admins its skip", () => {
    const waiting = status("orders.v2", {
      schema: "",
      warehouseTable: "ORDERS_V2",
      state: "Stopped",
      message:
        "Partition 2 of the topic orders.v2 holds messages from offset 40 to 41, written while the topic was out of its source, which are not the source's: resync the table.",
      skippable: true,
      resyncable: false,
      checkable: false,
      resync: {
        state: "Copying",
        automatic: false,
        message:
          "The message at partition 2, offset 3 has a value that is not Avro in Confluent's wire format.",
        stoppedAt: { partition: 2, offset: 3 },
      },
    });
    render(
      <ul>
        <TableRow table={waiting} now={now} destination="lake" admin />
      </ul>,
    );
    const item = screen.getByRole("listitem", { name: "orders.v2" });
    expect(item.textContent).toContain("Resyncing. The message at partition 2, offset 3");
    expect(item.textContent).toContain("The resync's copy waits at it");
    expect(item.textContent).toContain(
      "The resync under way puts it right once the message its copy waits at is skipped.",
    );
    expect(within(item).getByRole("button", { name: "Skip this message" })).toBeDefined();
    cleanup();
    render(
      <Dialog open>
        <DialogContent>
          <SkipMessageForm
            table={waiting}
            at={{ partition: 2, offset: 3 }}
            copy
            pending={false}
            error={null}
            onSkip={() => undefined}
          />
        </DialogContent>
      </Dialog>,
    );
    const dialog = screen.getByRole("dialog", { name: "Skip this message?" });
    expect(dialog.textContent).toContain("Partition 2, offset 3 of topic orders.v2.");
    expect(dialog.textContent).toContain("the resync's copy goes on from the next message");
  });

  test("is picked as a topic", () => {
    render(
      <DestinationTablePicker
        tables={[
          table("orders", { schema: "" }),
          table("refunds", {
            schema: "",
            available: false,
            reason: "It has not joined the source yet; the source's page says why.",
          }),
        ]}
        selected={[]}
        onChange={() => undefined}
        max={200}
        noun="topic"
      />,
    );
    const list = screen.getByRole("list", { name: "Topics" });
    expect(within(list).getByLabelText(/^orders/)).toBeDefined();
    expect(list.textContent).toContain("It has not joined the source yet");
    expect(screen.getByRole("status").textContent).toBe("No topic chosen yet.");
  });

  test("is chosen in the wizard's second step", () => {
    expect(wizardSteps("custom")[1]).toBe("Choose topics");
    expect(wizardSteps("postgres")[1]).toBe("Choose tables");
  });
});

describe("a resync's note", () => {
  test("says what it waits for, how many rows the source copied, and when it was done", () => {
    expect(resyncNote({ state: "Requested", automatic: false }, now)).toBe(
      "Resync requested: waiting for the destination's sink to start it.",
    );
    expect(
      resyncNote(
        { state: "Copying", automatic: false, rowsCopied: 1200, rowsEstimated: 5000 },
        now,
      ),
    ).toBe("Resyncing: the source copied 1,200 of about 5,000 rows.");
    expect(
      resyncNote(
        {
          state: "Copying",
          automatic: false,
          message: "Waiting for the source to copy the table again.",
        },
        now,
      ),
    ).toBe("Resyncing. Waiting for the source to copy the table again.");
    expect(resyncNote({ state: "Copying", automatic: true }, now)).toBe(
      "Copying the table anew: the source copies the table again.",
    );
    expect(
      resyncNote({ state: "Done", automatic: false, finishedAt: "2026-11-30T09:57:00Z" }, now),
    ).toBe("Resynced 3 minutes ago.");
    expect(
      resyncNote({ state: "Done", automatic: true, finishedAt: "2026-11-30T09:57:00Z" }, now),
    ).toBe(
      "Copied anew from the source 3 minutes ago, as its topic no longer held the first copy of its rows.",
    );
  });
});

describe("the setup page", () => {
  const checks = (ok: boolean): DestinationChecks => ({
    ok,
    checkedAt: "2026-11-30T09:00:00Z",
    results: [{ check: "authentication", status: ok ? "pass" : "fail", message: "" }],
  });
  const at = (extra: Partial<Destination>) =>
    initialStep({ ...destination, phase: "Pending", reason: "NotChecked", ...extra }, false);

  test("opens on the SQL, unless the checks run again or passed", () => {
    // A new destination's first checks run before the SQL can have.
    expect(at({ checking: true })).toBe(setupStep);
    expect(at({ checks: checks(false) })).toBe(setupStep);
    expect(at({ checking: true, checks: checks(false) })).toBe(verifyStep);
    expect(at({ checks: checks(true) })).toBe(startStep);
  });

  test("opens on the SQL when asked for it", () => {
    expect(initialStep({ ...destination, checks: checks(true) }, true)).toBe(setupStep);
  });
});
