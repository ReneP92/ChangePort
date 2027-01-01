import { afterEach, describe, expect, mock, test } from "bun:test";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { MemoryRouter } from "react-router";
import type {
  NumbersLeftOut as LeftOut,
  PostgresSource,
  SchemaChangeNotice,
  SourceTable,
  TableRef,
} from "@/api/client";
import { CheckList } from "@/pages/sources/CheckList";
import { withConfig } from "@/lib/withConfig";
import { NumbersLeftOut } from "@/pages/sources/NumbersLeftOut";
import { PhaseBadge } from "@/pages/sources/PhaseBadge";
import { SchemaChangeNotices } from "@/pages/sources/SchemaChanges";
import { SnapshotState, StatusNote } from "@/pages/sources/SourcePage";
import { TablePicker } from "@/pages/sources/TablePicker";

afterEach(cleanup);

const table = (name: string, extra: Partial<SourceTable> = {}): SourceTable => ({
  schema: "public",
  name,
  partitioned: false,
  estimatedRows: 1200,
  readable: true,
  keyed: true,
  rowSecurity: false,
  topic: `shop.public.${name}`,
  ...extra,
});

describe("TablePicker", () => {
  const tables = [
    table("orders"),
    table("events", { keyed: false, reason: "Its primary key has a timestamp column." }),
    table("invoices", { topicProblem: "Its topic shop.public.invoices exists already." }),
    table("customers", { estimatedRows: -1, partitioned: true }),
  ];

  test("disables the tables that cannot be synced, with the reason", () => {
    render(<TablePicker tables={tables} selected={[]} onChange={() => undefined} max={200} />);
    expect(screen.getByRole("checkbox", { name: /public\.orders/ }).hasAttribute("disabled")).toBe(
      false,
    );
    const events = screen.getByRole("checkbox", { name: /public\.events/ });
    expect(events.hasAttribute("disabled")).toBe(true);
    expect(screen.getByText("Its primary key has a timestamp column.")).toBeDefined();
    expect(
      screen.getByRole("checkbox", { name: /public\.invoices/ }).hasAttribute("disabled"),
    ).toBe(true);
    expect(screen.getByText("Its topic shop.public.invoices exists already.")).toBeDefined();
    const customers = screen.getByRole("checkbox", { name: /public\.customers/ }).closest("li");
    expect(customers?.textContent).toContain("Rows not counted yet");
    expect(customers?.textContent).toContain("Partitioned");
    expect(screen.getByRole("status").textContent).toBe("No table chosen yet.");
  });

  test("chooses tables, up to the most a source syncs", () => {
    const onChange = mock((chosen: TableRef[]) => chosen.length);
    const { rerender } = render(
      <TablePicker tables={tables} selected={[]} onChange={onChange} max={1} />,
    );
    fireEvent.click(screen.getByRole("checkbox", { name: /public\.orders/ }));
    expect(onChange).toHaveBeenLastCalledWith([{ schema: "public", name: "orders" }]);
    rerender(
      <TablePicker
        tables={tables}
        selected={[{ schema: "public", name: "orders" }]}
        onChange={onChange}
        max={1}
      />,
    );
    expect(
      screen.getByRole("checkbox", { name: /public\.customers/ }).hasAttribute("disabled"),
    ).toBe(true);
    expect(screen.getByRole("status").textContent).toContain("A source syncs at most 1 tables.");
  });

  test("shows a source's synced tables checked, and filters many tables", () => {
    const many = Array.from({ length: 10 }, (_, i) => table(`t${String(i)}`));
    render(
      <TablePicker
        tables={many}
        selected={[]}
        onChange={() => undefined}
        max={200}
        synced={[{ schema: "public", name: "t3" }]}
      />,
    );
    const synced = screen.getByRole("checkbox", { name: /public\.t3/ });
    expect(synced.getAttribute("data-state")).toBe("checked");
    expect(synced.hasAttribute("disabled")).toBe(true);
    fireEvent.change(screen.getByLabelText("Filter tables"), { target: { value: "T7" } });
    const list = screen.getByRole("list", { name: "Tables" });
    expect(within(list).getAllByRole("checkbox")).toHaveLength(1);
    expect(list.textContent).toContain("public.t7");
  });
});

describe("CheckList", () => {
  test("says what each check found, with its status", () => {
    render(
      <CheckList
        label="Checks"
        report={{
          ok: false,
          results: [
            { check: "reachable", status: "pass", message: "db.example.com:5432 answers." },
            { check: "wal_keep_size", status: "warn", message: "Set max_slot_wal_keep_size." },
            { check: "authentication", status: "fail", message: "The login failed." },
            {
              check: "version",
              status: "skipped",
              message: "Skipped until Changeport can log in.",
            },
          ],
        }}
      />,
    );
    const items = within(screen.getByRole("list", { name: "Checks" })).getAllByRole("listitem");
    expect(items.map((item) => within(item).getByRole("img").getAttribute("aria-label"))).toEqual([
      "Passed",
      "Warning",
      "Failed",
      "Skipped",
    ]);
    expect(items[2]?.textContent).toBe("LoginThe login failed.");
  });
});

const source: PostgresSource = {
  kind: "postgres",
  name: "shop",
  id: "k3x9q2",
  provider: "generic",
  role: "changeport_shop_k3x9q2",
  host: "db.example.com",
  port: 5432,
  database: "shop",
  tlsMode: "verify-full",
  tables: [],
  retentionMs: 604800000,
  state: "Running",
  phase: "Streaming",
  ready: true,
  reason: "Streaming",
  message: "Changes stream.",
  createdAt: "2026-10-30T09:00:00Z",
};

describe("PhaseBadge", () => {
  test("names each phase in words", () => {
    const cases: [Partial<PostgresSource>, string][] = [
      [{ phase: "Streaming" }, "Streaming"],
      [{ phase: "Snapshotting" }, "Copying rows"],
      [{ phase: "Stopped", reason: "Stopped" }, "Paused"],
      [{ phase: "Stopped", reason: "Stopping" }, "Pausing"],
      [{ phase: "Failed" }, "Failed"],
      [{ phase: "Pending" }, "Starting"],
      [{ phase: "Streaming", deleting: true }, "Being deleted"],
    ];
    for (const [change, want] of cases) {
      const { unmount } = render(<PhaseBadge source={{ ...source, ...change }} />);
      expect(screen.getByText(want)).toBeDefined();
      unmount();
    }
  });
});

describe("StatusNote", () => {
  test("says a source is paused only once its connector has stopped", () => {
    const cases: [Partial<PostgresSource>, string][] = [
      [{ state: "Stopped", phase: "Streaming", reason: "Streaming" }, "Pausing."],
      [
        {
          state: "Stopped",
          phase: "Stopped",
          reason: "Stopping",
          message: "The source is stopping.",
        },
        "Pausing.",
      ],
      [{ state: "Stopped", phase: "Stopped", reason: "Stopped" }, "Paused."],
      [{ state: "Running", phase: "Streaming", reason: "Streaming" }, "Changes stream."],
    ];
    for (const [change, want] of cases) {
      const { unmount } = render(<StatusNote source={{ ...source, ...change }} />);
      expect(screen.getByRole("status").textContent).toStartWith(want);
      unmount();
    }
  });
});

describe("SnapshotState", () => {
  test("shows a running copy's progress, capped at the estimate", () => {
    render(
      <SnapshotState
        table={{
          schema: "public",
          name: "orders",
          topic: "shop.public.orders",
          snapshot: "Running",
          rowsCopied: 1300,
          rowsEstimated: 1200,
        }}
      />,
    );
    const bar = screen.getByRole("progressbar", { name: "Copying public.orders" });
    expect(bar.getAttribute("aria-valuenow")).toBe("1200");
    expect(screen.getByText("1,300 of about 1,200")).toBeDefined();
  });

  test("shows a copy that has not reported a chunk yet as starting", () => {
    render(
      <SnapshotState
        table={{
          schema: "public",
          name: "orders",
          topic: "shop.public.orders",
          snapshot: "Running",
        }}
      />,
    );
    expect(screen.getByText("Starting the copy")).toBeDefined();
    expect(screen.queryByRole("progressbar")).toBeNull();
  });

  test("shows that a copy is made, and why it does not count yet", () => {
    const message = "The rows are copied, but Changeport could not check yet: no answer.";
    render(
      <SnapshotState
        table={{
          schema: "public",
          name: "orders",
          topic: "shop.public.orders",
          snapshot: "Verifying",
          rowsCopied: 1200,
          message,
        }}
      />,
    );
    expect(screen.getByText("Checking the copy")).toBeDefined();
    expect(screen.getByText(message)).toBeDefined();
  });

  test("shows why a copy waits", () => {
    render(
      <SnapshotState
        table={{
          schema: "public",
          name: "items",
          topic: "shop.public.items",
          snapshot: "Pending",
          message: "The publication does not publish public.items.",
        }}
      />,
    );
    expect(screen.getByText("Waiting")).toBeDefined();
    expect(screen.getByText("The publication does not publish public.items.")).toBeDefined();
  });
});

describe("NumbersLeftOut", () => {
  const value: LeftOut = { column: "total", lost: "Value", lastAt: "2027-01-01T09:00:00Z" };
  const row: LeftOut = { column: "id", lost: "Row", lastAt: "2027-01-01T09:01:00Z" };

  test("names each column, and whether its value or its row was left out", () => {
    render(withConfig(<NumbersLeftOut name="public.orders" columns={[row, value]} />));
    const section = screen.getByRole("region", { name: "Numbers left out of public.orders" });
    const [key, other, ...rest] = within(section).getAllByRole("listitem");
    expect(rest).toHaveLength(0);
    expect(key?.textContent).toStartWith(
      "Row left outKey column id had NaN or an infinite number.",
    );
    expect(other?.textContent).toStartWith("NullColumn total had NaN or an infinite number, which");
    expect(
      within(section)
        .getByRole("link", { name: /^What to do/ })
        .getAttribute("href"),
    ).toEndWith("/postgres.html#numbers-that-cant-be-stored");
  });

  test("shows nothing for a table without any, or while it is unknown", () => {
    const { container, rerender } = render(
      withConfig(<NumbersLeftOut name="public.orders" columns={[]} />),
    );
    expect(container.textContent).toBe("");
    rerender(withConfig(<NumbersLeftOut name="public.orders" columns={undefined} />));
    expect(container.textContent).toBe("");
  });
});

describe("SchemaChangeNotices", () => {
  const changes: SchemaChangeNotice[] = [
    {
      part: "Value",
      version: 2,
      severity: "Breaking",
      message:
        "Column qty went from int to long. Consumers still on the previous schema fail on new messages.",
      at: "2026-12-11T09:00:00Z",
    },
    {
      part: "Key",
      version: 2,
      severity: "Caution",
      message: "Column code no longer allows null.",
      at: "2026-12-11T09:01:00Z",
    },
  ];
  const readers = [
    { group: "billing", href: "/e/production/consumer-groups/billing" },
    { group: "search-indexer", href: "/e/production/consumer-groups/search-indexer" },
  ];

  test("shows members each change, how bad, and who reads the topic, without acknowledging", () => {
    render(
      <MemoryRouter>
        <SchemaChangeNotices name="public.orders" changes={changes} readers={readers} />
      </MemoryRouter>,
    );
    const notices = screen.getByRole("region", { name: "Schema changes of public.orders" });
    const [breaking, caution, ...rest] = within(notices).getAllByRole("listitem");
    expect(rest).toHaveLength(0);
    expect(breaking?.textContent).toStartWith("BreakingColumn qty went from int to long.");
    expect(caution?.textContent).toStartWith("CautionColumn code no longer allows null.");
    expect(within(notices).getByRole("link", { name: "billing" }).getAttribute("href")).toBe(
      "/e/production/consumer-groups/billing",
    );
    expect(within(notices).getByRole("link", { name: "search-indexer" })).toBeDefined();
    expect(within(notices).queryByRole("button")).toBeNull();
    expect(notices.textContent).toContain("An admin acknowledges them");
  });

  test("lets admins acknowledge exactly the changes shown", () => {
    const acknowledge = mock((changes: { part: string; version: number }[]) => changes.length);
    render(
      <MemoryRouter>
        <SchemaChangeNotices
          name="public.orders"
          changes={changes}
          readers={[]}
          onAcknowledge={acknowledge}
        />
      </MemoryRouter>,
    );
    const notices = screen.getByRole("region", { name: "Schema changes of public.orders" });
    expect(notices.textContent).toContain("No consumer group reads the topic yet.");
    fireEvent.click(within(notices).getByRole("button", { name: "Acknowledge" }));
    expect(acknowledge).toHaveBeenCalledWith([
      { part: "Value", version: 2 },
      { part: "Key", version: 2 },
    ]);
  });

  test("says while it looks for the readers, and when it cannot list them", () => {
    const { rerender } = render(
      <MemoryRouter>
        <SchemaChangeNotices name="public.orders" changes={changes} readers={undefined} />
      </MemoryRouter>,
    );
    const notices = screen.getByRole("region", { name: "Schema changes of public.orders" });
    expect(notices.textContent).toContain("Looking for the consumer groups that read the topic.");
    rerender(
      <MemoryRouter>
        <SchemaChangeNotices
          name="public.orders"
          changes={changes}
          readers={undefined}
          readersError="The cluster is not ready."
        />
      </MemoryRouter>,
    );
    expect(notices.textContent).toContain(
      "Changeport cannot list the consumer groups that read the topic: The cluster is not ready.",
    );
  });

  test("shows an acknowledgement under way, and why one failed", () => {
    const { rerender } = render(
      <MemoryRouter>
        <SchemaChangeNotices
          name="public.orders"
          changes={changes}
          readers={[]}
          onAcknowledge={() => undefined}
          acknowledging
        />
      </MemoryRouter>,
    );
    const button = screen.getByRole("button", { name: "Acknowledging" });
    expect(button.hasAttribute("disabled")).toBe(true);
    rerender(
      <MemoryRouter>
        <SchemaChangeNotices
          name="public.orders"
          changes={changes}
          readers={[]}
          onAcknowledge={() => undefined}
          error="Look at its tables again, and acknowledge them then."
        />
      </MemoryRouter>,
    );
    expect(screen.getByRole("alert").textContent).toBe(
      "Look at its tables again, and acknowledge them then.",
    );
    expect(screen.getByRole("button", { name: "Acknowledge" }).hasAttribute("disabled")).toBe(
      false,
    );
  });

  test("shows nothing for a table without changes to acknowledge", () => {
    const { container } = render(
      <MemoryRouter>
        <SchemaChangeNotices name="public.orders" changes={[]} readers={readers} />
      </MemoryRouter>,
    );
    expect(container.textContent).toBe("");
  });
});
