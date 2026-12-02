import type { ReactNode } from "react";
import { CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Label } from "@/components/ui/label";
import { RadioGroupItem } from "@/components/ui/radio-group";
import { cn } from "@/lib/utils";

/**
 * A wizard's steps, the current one marked: numbered in a row, or on
 * phones, where the row does not fit, as "Step 2 of 5".
 */
export function WizardSteps({ steps, step }: { steps: readonly string[]; step: number }) {
  return (
    <header className="flex flex-col gap-3">
      <p className="text-sm text-muted-foreground sm:hidden">
        Step {step + 1} of {steps.length}: {steps[step]}
      </p>
      <ol aria-label="Steps" className="flex flex-wrap gap-x-2 gap-y-1 text-sm max-sm:hidden">
        {steps.map((name, i) => (
          <li
            key={name}
            aria-current={i === step ? "step" : undefined}
            className={cn(
              "flex items-center gap-2",
              i === step ? "font-medium text-foreground" : "text-muted-foreground",
            )}
          >
            <span
              className={cn(
                "flex size-5 items-center justify-center rounded-full border text-xs tabular-nums",
                i < step && "border-primary bg-primary text-primary-foreground",
                i === step && "border-foreground",
              )}
            >
              {i + 1}
            </span>
            {name}
            {i < steps.length - 1 && (
              <span aria-hidden className="text-muted-foreground/60">
                ›
              </span>
            )}
          </li>
        ))}
      </ol>
    </header>
  );
}

/** A wizard step's heading, what it is for, and its fields. */
export function StepCard({
  title,
  description,
  children,
}: {
  title: string;
  description: ReactNode;
  children: ReactNode;
}) {
  return (
    <>
      <CardHeader>
        <CardTitle>
          <h2>{title}</h2>
        </CardTitle>
        <CardDescription>{description}</CardDescription>
      </CardHeader>
      <CardContent className="flex flex-col gap-5">{children}</CardContent>
    </>
  );
}

/** A labelled field, with a hint or, instead, its problem. */
export function Field({
  id,
  label,
  hint,
  problem,
  children,
}: {
  id: string;
  label: string;
  hint?: ReactNode;
  problem: string | null;
  children: ReactNode;
}) {
  return (
    <div className="flex flex-col gap-2">
      <Label htmlFor={id}>{label}</Label>
      {children}
      {hint && !problem && <p className="text-sm text-muted-foreground">{hint}</p>}
      {problem && (
        <p id={`${id}-problem`} className="text-sm text-destructive">
          {problem}
        </p>
      )}
    </div>
  );
}

/** One choice of a RadioGroup, with what it means. */
export function Choice({
  name,
  value,
  title,
  children,
}: {
  name: string;
  value: string;
  title: string;
  children: ReactNode;
}) {
  const id = `${name}-${value}`;
  return (
    <div className="flex items-start gap-3">
      <RadioGroupItem value={value} id={id} className="mt-0.5" />
      <Label htmlFor={id} className="flex flex-col items-start gap-1 font-normal">
        <span className="font-medium">{title}</span>
        <span className="leading-snug text-muted-foreground">{children}</span>
      </Label>
    </div>
  );
}
