import createClient, { type Client, type Middleware } from "openapi-fetch";
import type { components, paths } from "@/api/schema";
import { environmentFromPath, environmentHeader } from "@/lib/environments";

export type Customer = components["schemas"]["Customer"];
export type Fleet = components["schemas"]["Fleet"];
export type FleetCluster = components["schemas"]["FleetCluster"];
export type OperatorAlert = components["schemas"]["OperatorAlert"];
export type Me = components["schemas"]["Me"];
export type Problem = components["schemas"]["Problem"];
export type Connection = components["schemas"]["Connection"];
export type Health = components["schemas"]["Health"];
export type Topic = components["schemas"]["Topic"];
export type Throughput = components["schemas"]["Throughput"];
export type TopicPolicy = components["schemas"]["TopicPolicy"];
export type NewTopic = components["schemas"]["NewTopic"];
export type TopicChange = components["schemas"]["TopicChange"];
export type NewCustomer = components["schemas"]["NewCustomer"];
export type NewEnvironment = components["schemas"]["NewEnvironment"];
export type ConsumerGroupLag = components["schemas"]["ConsumerGroupLag"];
export type PositionChange = components["schemas"]["PositionChange"];
export type PositionPreview = components["schemas"]["PositionPreview"];
export type TopicPosition = components["schemas"]["TopicPosition"];
export type Usage = components["schemas"]["Usage"];
export type UsageDay = components["schemas"]["UsageDay"];
export type EnvironmentUsage = components["schemas"]["EnvironmentUsage"];
/** A source of either kind, told apart by its kind. */
export type Source = components["schemas"]["Source"];
export type SourceKind = components["schemas"]["SourceKind"];
export type PostgresSource = components["schemas"]["PostgresSource"];
export type CustomSource = components["schemas"]["CustomSource"];
export type CustomSourceActivity = components["schemas"]["CustomSourceActivity"];
export type CustomSourceActivityDetail = components["schemas"]["CustomSourceActivityDetail"];
export type TopicSource = components["schemas"]["TopicSource"];
export type NewCustomSource = components["schemas"]["NewCustomSource"];
export type SourceOptions = components["schemas"]["SourceOptions"];
export type SourceSQL = components["schemas"]["SourceSQL"];
export type SourceSQLRequest = components["schemas"]["SourceSQLRequest"];
export type SetupSQLRequest = components["schemas"]["SetupSQLRequest"];
export type SourceConnection = components["schemas"]["SourceConnection"];
export type SourceCheckRequest = components["schemas"]["SourceCheckRequest"];
export type CheckReport = components["schemas"]["CheckReport"];
export type CheckResult = components["schemas"]["CheckResult"];
export type SourceTable = components["schemas"]["SourceTable"];
export type SlotHealth = components["schemas"]["SlotHealth"];
export type SourceCatalog = components["schemas"]["SourceCatalog"];
export type SourceChange = components["schemas"]["SourceChange"];
export type NumbersLeftOut = components["schemas"]["NumbersLeftOut"];
export type SchemaChangeNotice = components["schemas"]["SchemaChangeNotice"];
export type SchemaChangeRef = components["schemas"]["SchemaChangeRef"];
export type SchemaChangesAcknowledgement = components["schemas"]["SchemaChangesAcknowledgement"];
export type NewSource = components["schemas"]["NewSource"];
export type TableRef = components["schemas"]["TableRef"];
export type Provider = components["schemas"]["Provider"];
export type Destination = components["schemas"]["Destination"];
export type DestinationOptions = components["schemas"]["DestinationOptions"];
export type DestinationTable = components["schemas"]["DestinationTable"];
export type DestinationTableStatus = components["schemas"]["DestinationTableStatus"];
export type TableDelivery = components["schemas"]["TableDelivery"];
export type MessagePlace = components["schemas"]["MessagePlace"];
export type TableRowCheck = components["schemas"]["TableRowCheck"];
export type RowCheckRange = components["schemas"]["RowCheckRange"];
export type TableResync = components["schemas"]["TableResync"];
export type DestinationChecks = components["schemas"]["DestinationChecks"];
export type DestinationSQL = components["schemas"]["DestinationSQL"];
export type DestinationChange = components["schemas"]["DestinationChange"];
export type NewDestination = components["schemas"]["NewDestination"];
export type Pace = components["schemas"]["Pace"];
export type Alert = components["schemas"]["Alert"];
export type AlertList = components["schemas"]["AlertList"];
export type AlertSettings = components["schemas"]["AlertSettings"];
export type AlertThresholds = components["schemas"]["AlertThresholds"];
export type ReceiverKind = components["schemas"]["ReceiverKind"];
export type ThroughputRange = components["schemas"]["TimeRange"];
export type TimelineEvent = components["schemas"]["TimelineEvent"];
export type TailMessage = components["schemas"]["TailMessage"];
export type Topology = components["schemas"]["Topology"];
export type TopologyPipeline = components["schemas"]["TopologyPipeline"];
export type TopologyWarehouseTable = components["schemas"]["TopologyWarehouseTable"];
export type Diagnosis = components["schemas"]["Diagnosis"];
export type HealthStatus = components["schemas"]["HealthStatus"];
export type HealthLevel = components["schemas"]["HealthLevel"];
export type HealthHistory = components["schemas"]["HealthHistory"];
export type TransactionsSummary = components["schemas"]["TransactionsSummary"];
export type TopicProducers = components["schemas"]["TopicProducers"];
export type Team = components["schemas"]["Team"];
export type Environment = components["schemas"]["Environment"];
export type Environments = components["schemas"]["Environments"];
export type EnvironmentChange = components["schemas"]["EnvironmentChange"];
export type TeamRole = components["schemas"]["TeamRole"];
export type TailPayload = components["schemas"]["TailPayload"];
export type TailSkipped = components["schemas"]["TailSkipped"];
export type TrialRequest = components["schemas"]["TrialRequest"];
export type NewTrialRequest = components["schemas"]["NewTrialRequest"];
export type TrialThroughput = components["schemas"]["TrialThroughput"];
export type TrialRetention = components["schemas"]["TrialRetention"];
export type TrialApproval = components["schemas"]["TrialApproval"];
export type TrialChange = components["schemas"]["TrialChange"];
export type CustomerTrial = components["schemas"]["CustomerTrial"];

/** An error the console's API answered, with its problem description. */
export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly problem?: Problem,
  ) {
    super(problem?.title ?? `The console answered ${String(status)}`);
    this.name = "ApiError";
  }
}

/** What went wrong, for people: the problem's detail, or its title. */
export function errorText(error: Error): string {
  return error instanceof ApiError ? (error.problem?.detail ?? error.message) : error.message;
}

export type ApiClient = Client<paths>;

/** Creates a client of the console's API that sends the session token. */
export function createApiClient(getToken: () => Promise<string | null>): ApiClient {
  const client = createClient<paths>({ baseUrl: window.location.origin });
  const authenticate: Middleware = {
    async onRequest({ request }) {
      const token = await getToken();
      if (token) {
        request.headers.set("Authorization", `Bearer ${token}`);
      }
      // The environment the page is in, whose cluster customer routes act
      // on, unless the request names another.
      const environment = environmentFromPath(window.location.pathname);
      if (environment !== undefined && !request.headers.has(environmentHeader)) {
        request.headers.set(environmentHeader, environment);
      }
      return request;
    },
  };
  client.use(authenticate);
  return client;
}

/** Returns data, or throws the API's error. */
export function unwrap<T>(result: { data?: T; error?: unknown; response: Response }): T {
  if (result.data !== undefined) {
    return result.data;
  }
  throw new ApiError(result.response.status, result.error as Problem | undefined);
}
