import { useState } from "react";
import type { Customer } from "@/api/client";
import { useConnection, useDownloadClientProperties } from "@/api/queries";
import { Button } from "@/components/ui/button";
import connectingExamples from "@/lib/connecting-examples.json";
import { readingEnvironment } from "@/lib/examples";
import { onboardingExamples } from "@/lib/onboarding";
import { Examples, type Program } from "@/pages/connect/Examples";
import { StepTitle } from "@/pages/welcome/StepTitle";

const programs: [Program, Program] = [
  { title: "Send a message", examples: onboardingExamples(connectingExamples.writing) },
  { title: "Read it back", examples: onboardingExamples(connectingExamples.reading) },
];

/**
 * How the customer's apps connect: client.properties, the variables the
 * examples read, and the connection guide's programs in their language, one
 * that writes to the topic and one that reads it.
 */
export function ConnectStep({
  customer,
  admin,
  topic,
}: {
  customer: Customer;
  admin: boolean;
  topic: string;
}) {
  const connection = useConnection();
  const download = useDownloadClientProperties();
  const [downloadError, setDownloadError] = useState<string | null>(null);
  const bootstrap = connection.data?.bootstrapAddress ?? customer.bootstrapAddress ?? "";
  const username = connection.data?.username ?? "admin";
  return (
    <>
      <StepTitle>Connect your app</StepTitle>
      <p className="text-muted-foreground">
        Your apps connect over TLS with a username and password, which{" "}
        <code>client.properties</code> holds.{" "}
        {admin
          ? "Download it into your app's folder, set these variables there, and pick your language."
          : "Ask an admin of your organization for it, save it in your app's folder as client.properties, set these variables there, and pick your language."}
      </p>
      {admin && (
        <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
          <Button
            variant="outline"
            onClick={() => {
              setDownloadError(null);
              download().catch((error: unknown) => {
                setDownloadError(error instanceof Error ? error.message : String(error));
              });
            }}
          >
            Download client.properties
          </Button>
          <span className="text-muted-foreground">It holds the password; keep it secret.</span>
        </div>
      )}
      {downloadError && (
        <p role="alert" className="text-destructive">
          {downloadError}
        </p>
      )}
      <Examples
        programs={programs}
        environment={readingEnvironment({ bootstrap, username, topic })}
      />
      <p className="text-muted-foreground">
        Save the two programs in files of their own. One sends a message to {topic}, and the other
        reads it back as a consumer group. Run them in the next step, and watch your message arrive.
      </p>
    </>
  );
}
