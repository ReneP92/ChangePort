import { Link } from "react-router";
import type { TopicSource } from "@/api/client";
import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";
import { useEnvironmentPath } from "@/lib/useEnvironment";

/** A badge per source that writes a topic, each linking to its source. */
export function SourceBadges({
  sources,
  className,
}: {
  sources: TopicSource[];
  className?: string;
}) {
  const envPath = useEnvironmentPath();
  return sources.map((source) => (
    <Badge key={source.name} variant="outline" className={cn(className)} asChild>
      <Link
        to={envPath(`/sources/${source.name}`)}
        title={`${source.kind === "postgres" ? "Postgres" : "Custom"} source ${source.name} writes this topic`}
      >
        <span className="truncate">Source {source.name}</span>
      </Link>
    </Badge>
  ));
}
