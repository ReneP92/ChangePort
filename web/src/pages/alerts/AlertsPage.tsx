import { useState } from "react";
import {
  errorText,
  type AlertSettings,
  type AlertThresholds,
  type ReceiverKind,
} from "@/api/client";
import {
  useAlertSettings,
  useAlerts,
  useChangeAlertSettings,
  useRemoveAlertReceiver,
  useSetAlertReceiver,
} from "@/api/queries";
import { Page } from "@/components/Page";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Checkbox } from "@/components/ui/checkbox";
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { formatDuration } from "@/lib/format";
import { useEnvironmentCrumb } from "@/lib/useEnvironment";
import { CustomerArea } from "@/pages/CustomerArea";
import { AlertRows } from "@/pages/alerts/ActiveAlerts";

/**
 * The customer's alerts about their own applications: those that are
 * active, live; their thresholds; and where else they go. Admins change the
 * last two.
 */
export function AlertsPage() {
  return <CustomerArea>{(_, admin) => <Alerts admin={admin} />}</CustomerArea>;
}

function Alerts({ admin }: { admin: boolean }) {
  const settings = useAlertSettings();
  // Above the form, which saved settings renew, so that it can say it saved.
  const change = useChangeAlertSettings();
  const crumbs = useEnvironmentCrumb();
  return (
    <Page
      crumbs={crumbs}
      title="Alerts"
      description="Changeport watches how your applications use your cluster: consumer groups that fall behind or stop, clients that are throttled, and requests that fail; your sources, which may fall behind, hold back history in your database, or change in a way that breaks consumers; and your Snowflake destinations, whose tables may fall behind or stop."
    >
      <ActiveCard />
      {settings.isPending && <p className="text-sm text-muted-foreground">Loading settings</p>}
      {settings.isError && <p className="text-sm text-destructive">{errorText(settings.error)}</p>}
      {settings.data && (
        <>
          <ThresholdsCard
            // A new form for new settings, such as after another admin's change.
            key={JSON.stringify(settings.data.thresholds)}
            settings={settings.data}
            admin={admin}
            change={change}
          />
          <ReceiversCard settings={settings.data} admin={admin} />
        </>
      )}
    </Page>
  );
}

function ActiveCard() {
  const alerts = useAlerts();
  return (
    <Card>
      <CardHeader>
        <CardTitle>
          <h2>Active</h2>
        </CardTitle>
        <CardDescription>Alerts show here as they fire, and go once they clear.</CardDescription>
      </CardHeader>
      <CardContent className="text-sm">
        {alerts.isPending && <p className="text-muted-foreground">Loading alerts</p>}
        {alerts.isError && <p className="text-destructive">{errorText(alerts.error)}</p>}
        {alerts.data?.length === 0 && <p className="text-muted-foreground">All is well.</p>}
        {alerts.data && alerts.data.length > 0 && <AlertRows alerts={alerts.data} />}
      </CardContent>
    </Card>
  );
}

/** A threshold's value: how it reads, and how it converts. */
interface ThresholdValue {
  unit: string;
  min: number;
  max: number;
  /** The value in the API's unit, and back, from the form's. */
  get: (t: AlertThresholds) => number;
  set: (t: AlertThresholds, value: number) => AlertThresholds;
  format: (t: AlertThresholds) => string;
}

/** One alert of the form, with its threshold, or only on or off. */
interface Threshold {
  key: keyof AlertThresholds;
  /** What the alert is about: the customer's applications, sources or Snowflake destinations. */
  group: "applications" | "sources" | "destinations";
  title: string;
  description: string;
  value?: ThresholdValue;
}

const thresholds: Threshold[] = [
  {
    key: "consumerLag",
    group: "applications",
    title: "A consumer group falls behind",
    description: "When its oldest unconsumed message on a topic is older than",
    value: {
      unit: "minutes",
      min: 1,
      max: 1440,
      get: (t) => t.consumerLag.seconds / 60,
      set: (t, value) => ({ ...t, consumerLag: { ...t.consumerLag, seconds: value * 60 } }),
      format: (t) => formatDuration(t.consumerLag.seconds),
    },
  },
  {
    key: "consumerStuck",
    group: "applications",
    title: "A consumer group is stuck",
    description: "When it has not committed on a topic, while messages wait and arrive, for",
    value: {
      unit: "minutes",
      min: 5,
      max: 1440,
      get: (t) => t.consumerStuck.seconds / 60,
      set: (t, value) => ({ ...t, consumerStuck: { ...t.consumerStuck, seconds: value * 60 } }),
      format: (t) => formatDuration(t.consumerStuck.seconds),
    },
  },
  {
    key: "throttling",
    group: "applications",
    title: "A client is throttled",
    description: "When the brokers delay a client's requests, for 5 minutes, by more than",
    value: {
      unit: "ms",
      min: 10,
      max: 60000,
      get: (t) => t.throttling.milliseconds,
      set: (t, value) => ({ ...t, throttling: { ...t.throttling, milliseconds: value } }),
      format: (t) => `${String(t.throttling.milliseconds)} ms`,
    },
  },
  {
    key: "errors",
    group: "applications",
    title: "Requests fail",
    description:
      "When, for 5 minutes, the share of a topic's requests or a producer's records that fail is over",
    value: {
      unit: "%",
      min: 1,
      max: 100,
      get: (t) => t.errors.percent,
      set: (t, value) => ({ ...t, errors: { ...t.errors, percent: value } }),
      format: (t) => `${String(t.errors.percent)}%`,
    },
  },
  {
    key: "sourceBehind",
    group: "sources",
    title: "A source is behind its database",
    description:
      "When, for 5 minutes, the changes a source writes happened in its database longer ago than",
    value: {
      unit: "minutes",
      min: 1,
      max: 1440,
      get: (t) => t.sourceBehind.seconds / 60,
      set: (t, value) => ({ ...t, sourceBehind: { ...t.sourceBehind, seconds: value * 60 } }),
      format: (t) => formatDuration(t.sourceBehind.seconds),
    },
  },
  {
    key: "sourceRetainedWAL",
    group: "sources",
    title: "A source holds back a lot of history",
    description:
      "When, for 30 minutes, a database without max_slot_wal_keep_size keeps more of a source's history than",
    value: {
      unit: "GB",
      min: 1,
      max: 10000,
      get: (t) => t.sourceRetainedWAL.gigabytes,
      set: (t, value) => ({
        ...t,
        sourceRetainedWAL: { ...t.sourceRetainedWAL, gigabytes: value },
      }),
      format: (t) => `${String(t.sourceRetainedWAL.gigabytes)} GB`,
    },
  },
  {
    key: "sourceSlotFilling",
    group: "sources",
    title: "A source's slot is filling up",
    description:
      "When, for 10 minutes, a source's slot keeps more of what its database's max_slot_wal_keep_size allows than",
    value: {
      unit: "%",
      min: 10,
      max: 95,
      get: (t) => t.sourceSlotFilling.percent,
      set: (t, value) => ({ ...t, sourceSlotFilling: { ...t.sourceSlotFilling, percent: value } }),
      format: (t) => `${String(t.sourceSlotFilling.percent)}%`,
    },
  },
  {
    key: "sourceSchemaChange",
    group: "sources",
    title: "A schema change can break consumers",
    description:
      "When a Postgres source's table, or the schema of a topic custom sources write, changes in a way that makes its consumers fail or read wrong values, until an admin acknowledges the change.",
  },
  {
    key: "sourceNumbersLeftOut",
    group: "sources",
    title: "A source has numbers that can't be stored",
    description:
      "When a Postgres source reads a NaN or an infinite number in a numeric column, until a day after the last one. It arrives as null, or its row is left out if the column is in the table's key.",
  },
  {
    key: "destinationBehind",
    group: "destinations",
    title: "A destination's table is behind",
    description:
      "When, for 5 minutes, a table has not caught up with its source for longer than its destination's pace plus",
    value: {
      unit: "minutes",
      min: 1,
      max: 1440,
      get: (t) => t.destinationBehind.seconds / 60,
      set: (t, value) => ({
        ...t,
        destinationBehind: { ...t.destinationBehind, seconds: value * 60 },
      }),
      format: (t) => formatDuration(t.destinationBehind.seconds),
    },
  },
  {
    key: "destinationStreamBehind",
    group: "destinations",
    title: "A streaming table is behind",
    description:
      "When a table of a streaming destination, or the source it follows, is behind for longer than",
    value: {
      unit: "minutes",
      min: 1,
      max: 1440,
      get: (t) => t.destinationStreamBehind.seconds / 60,
      set: (t, value) => ({
        ...t,
        destinationStreamBehind: { ...t.destinationStreamBehind, seconds: value * 60 },
      }),
      format: (t) => formatDuration(t.destinationStreamBehind.seconds),
    },
  },
  {
    key: "destinationStopped",
    group: "destinations",
    title: "A destination's table stopped",
    description:
      "When, for 5 minutes, a table is stopped, as when the account no longer lets Changeport in or a change cannot land.",
  },
  {
    key: "destinationRowCounts",
    group: "destinations",
    title: "A destination's row counts differ",
    description:
      "When a table has fewer or more rows in Snowflake than in Postgres, counted twice. Changeport's operators are told too, also while this is off.",
  },
];

const groups = [
  { key: "applications", title: "Your applications" },
  { key: "sources", title: "Sources" },
  { key: "destinations", title: "Snowflake destinations" },
] as const;

function ThresholdsCard({
  settings,
  admin,
  change,
}: {
  settings: AlertSettings;
  admin: boolean;
  change: ReturnType<typeof useChangeAlertSettings>;
}) {
  const [draft, setDraft] = useState(settings.thresholds);
  // What admins type, as typed, until it is a number.
  const [typed, setTyped] = useState<Partial<Record<keyof AlertThresholds, string>>>({});
  const invalid = thresholds.filter(({ value: v }) => {
    if (!v) {
      return false;
    }
    const value = v.get(draft);
    return !Number.isInteger(value) || value < v.min || value > v.max;
  });
  const changed = JSON.stringify(draft) !== JSON.stringify(settings.thresholds);
  return (
    <Card>
      <CardHeader>
        <CardTitle>
          <h2>When alerts fire</h2>
        </CardTitle>
        <CardDescription>
          {admin
            ? "Changes take effect within two minutes."
            : "Ask an admin of your organization to change these."}
        </CardDescription>
      </CardHeader>
      <CardContent>
        <form
          className="flex flex-col gap-5 text-sm"
          onSubmit={(event) => {
            event.preventDefault();
            if (invalid.length === 0) {
              change.mutate(draft);
            }
          }}
        >
          {groups.map((group) => (
            <section
              key={group.key}
              aria-labelledby={`thresholds-${group.key}`}
              className="flex flex-col gap-3"
            >
              <h3 id={`thresholds-${group.key}`} className="font-medium">
                {group.title}
              </h3>
              <ul className="flex flex-col divide-y">
                {thresholds
                  .filter((threshold) => threshold.group === group.key)
                  .map((threshold) => {
                    const enabled = draft[threshold.key].enabled;
                    const v = threshold.value;
                    const id = `threshold-${threshold.key}`;
                    const bad = invalid.includes(threshold);
                    return (
                      <li
                        key={threshold.key}
                        className="flex flex-col gap-3 py-3 first:pt-0 last:pb-0 sm:flex-row sm:items-center sm:justify-between"
                      >
                        <div className="flex items-start gap-3">
                          <Checkbox
                            id={`${id}-enabled`}
                            className="mt-0.5"
                            checked={enabled}
                            disabled={!admin}
                            onCheckedChange={(checked) => {
                              setDraft({
                                ...draft,
                                [threshold.key]: {
                                  ...draft[threshold.key],
                                  enabled: checked === true,
                                },
                              });
                            }}
                          />
                          <div className="flex flex-col gap-0.5">
                            <Label htmlFor={`${id}-enabled`}>{threshold.title}</Label>
                            <span className="text-muted-foreground">
                              {threshold.description}
                              {!admin && v && ` ${v.format(settings.thresholds)}.`}
                              {!admin && !settings.thresholds[threshold.key].enabled && " Off."}
                            </span>
                          </div>
                        </div>
                        {admin && v && (
                          <div className="flex shrink-0 flex-col gap-1 pl-7 sm:items-end sm:pl-0">
                            <div className="flex items-center gap-2">
                              <Input
                                id={id}
                                aria-label={`${threshold.title}, in ${v.unit}`}
                                aria-invalid={bad}
                                type="number"
                                inputMode="numeric"
                                min={v.min}
                                max={v.max}
                                className="w-24 text-right tabular-nums"
                                disabled={!enabled}
                                value={typed[threshold.key] ?? String(v.get(draft))}
                                onChange={(event) => {
                                  setTyped({ ...typed, [threshold.key]: event.target.value });
                                  const value = Number(event.target.value);
                                  setDraft(v.set(draft, event.target.value === "" ? NaN : value));
                                }}
                              />
                              <span className="w-14 text-muted-foreground">{v.unit}</span>
                            </div>
                            <span
                              className={bad ? "text-destructive" : "text-xs text-muted-foreground"}
                            >
                              {bad
                                ? `From ${String(v.min)} to ${String(v.max)}`
                                : `Default ${v.format(settings.defaults)}`}
                            </span>
                          </div>
                        )}
                      </li>
                    );
                  })}
              </ul>
            </section>
          ))}
          {admin && (
            <div className="flex items-center gap-3">
              <Button type="submit" disabled={!changed || invalid.length > 0 || change.isPending}>
                {change.isPending ? "Saving" : "Save"}
              </Button>
              {change.isSuccess && !changed && (
                <span role="status" className="text-muted-foreground">
                  Saved
                </span>
              )}
              {change.error && (
                <span role="alert" className="text-destructive">
                  {errorText(change.error)}
                </span>
              )}
            </div>
          )}
        </form>
      </CardContent>
    </Card>
  );
}

/** One receiver: what it is, and what to enter for it. */
interface Receiver {
  kind: ReceiverKind;
  title: string;
  description: string;
  label: string;
  placeholder: string;
}

const receivers: Receiver[] = [
  {
    kind: "slack",
    title: "Slack",
    description: "Posts to a channel through an incoming webhook, as alerts fire and resolve.",
    label: "Incoming webhook URL",
    placeholder: "https://hooks.slack.com/services/…",
  },
  {
    kind: "pagerDuty",
    title: "PagerDuty",
    description: "Raises and resolves incidents through an Events API v2 integration.",
    label: "Integration routing key",
    placeholder: "32 letters and digits",
  },
  {
    kind: "webhook",
    title: "Webhook",
    description: "Posts Alertmanager's webhook JSON to your URL, as alerts fire and resolve.",
    label: "Webhook URL",
    placeholder: "https://alerts.example.com/changeport",
  },
];

function ReceiversCard({ settings, admin }: { settings: AlertSettings; admin: boolean }) {
  return (
    <Card>
      <CardHeader>
        <CardTitle>
          <h2>Where alerts go</h2>
        </CardTitle>
        <CardDescription>
          Every alert shows here and on the overview. Changeport keeps what you enter where nobody
          can read it back, so to change one, enter it again.
        </CardDescription>
      </CardHeader>
      <CardContent>
        <ul className="flex flex-col divide-y text-sm">
          {receivers.map((receiver) => (
            <ReceiverRow
              key={receiver.kind}
              receiver={receiver}
              hint={settings.receivers[receiver.kind]?.hint}
              set={settings.receivers[receiver.kind] !== undefined}
              admin={admin}
            />
          ))}
        </ul>
      </CardContent>
    </Card>
  );
}

function ReceiverRow({
  receiver,
  hint,
  set,
  admin,
}: {
  receiver: Receiver;
  hint: string | undefined;
  set: boolean;
  admin: boolean;
}) {
  const remove = useRemoveAlertReceiver(receiver.kind);
  return (
    <li className="flex flex-col gap-3 py-3 first:pt-0 last:pb-0 sm:flex-row sm:items-center sm:justify-between">
      <div className="flex min-w-0 flex-col gap-0.5">
        <h3 className="font-medium">{receiver.title}</h3>
        <span className="text-muted-foreground">{receiver.description}</span>
        <span className={set ? "[overflow-wrap:anywhere]" : "text-muted-foreground"}>
          {set ? (hint ?? "Set") : "Not set"}
        </span>
        {remove.error && (
          <span role="alert" className="text-destructive">
            {errorText(remove.error)}
          </span>
        )}
      </div>
      {admin && (
        <div className="flex shrink-0 gap-2">
          <ReceiverDialog receiver={receiver} set={set} />
          {set && (
            <Button
              variant="outline"
              disabled={remove.isPending}
              onClick={() => {
                remove.mutate();
              }}
            >
              {remove.isPending ? "Removing" : "Remove"}
            </Button>
          )}
        </div>
      )}
    </li>
  );
}

function ReceiverDialog({ receiver, set }: { receiver: Receiver; set: boolean }) {
  const [open, setOpen] = useState(false);
  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger asChild>
        <Button variant="outline">{set ? "Change" : "Set up"}</Button>
      </DialogTrigger>
      <DialogContent>
        {open && (
          <ReceiverForm
            receiver={receiver}
            onSet={() => {
              setOpen(false);
            }}
          />
        )}
      </DialogContent>
    </Dialog>
  );
}

function ReceiverForm({ receiver, onSet }: { receiver: Receiver; onSet: () => void }) {
  const setReceiver = useSetAlertReceiver(receiver.kind);
  const [value, setValue] = useState("");
  const id = `receiver-${receiver.kind}`;
  return (
    <form
      className="flex flex-col gap-5"
      onSubmit={(event) => {
        event.preventDefault();
        if (value.trim() !== "") {
          setReceiver.mutate(value, { onSuccess: onSet });
        }
      }}
    >
      <DialogHeader>
        <DialogTitle>Send alerts to {receiver.title}</DialogTitle>
        <DialogDescription>{receiver.description}</DialogDescription>
      </DialogHeader>
      <div className="flex flex-col gap-2">
        <Label htmlFor={id}>{receiver.label}</Label>
        <Input
          id={id}
          type="password"
          autoComplete="off"
          spellCheck={false}
          placeholder={receiver.placeholder}
          value={value}
          aria-invalid={setReceiver.isError}
          onChange={(event) => {
            setValue(event.target.value);
          }}
        />
      </div>
      {setReceiver.error && (
        <p role="alert" className="text-sm text-destructive">
          {errorText(setReceiver.error)}
        </p>
      )}
      <DialogFooter>
        <DialogClose asChild>
          <Button type="button" variant="outline">
            Cancel
          </Button>
        </DialogClose>
        <Button type="submit" disabled={value.trim() === "" || setReceiver.isPending}>
          {setReceiver.isPending ? "Saving" : "Save"}
        </Button>
      </DialogFooter>
    </form>
  );
}
