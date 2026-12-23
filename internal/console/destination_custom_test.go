package console

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/topics"
)

// addShopLake adds a destination of the custom source shop-app delivering
// the topics.
func (f *fakeDestinations) addShopLake(topics ...string) *v1alpha1.SnowflakeDestination {
	destination := f.addWarehouse()
	destination.Name, destination.Spec.Source, destination.Spec.CustomSource, destination.Spec.Topics = "shop-lake", "", "shop-app", topics
	return destination
}

const newShopDestination = `{"name":"shop-lake","source":"shop-app","account":"ACME-ANALYTICS","database":"acme_analytics",` +
	`"schema":"shop","warehouse":"changeport_wh","topics":["orders","orders.v2"]}`

// A custom source's topics land in tables named after them, once they
// joined the source.
func TestTheTopicPickerSaysWhereEachTopicLands(t *testing.T) {
	f := newFixture(t)
	shop := f.customSources.addShop("orders", "orders.v2", "orders-v2", "_changeport_x", "refunds")
	shop.Status.Topics = slices.DeleteFunc(shop.Status.Topics, func(topic v1alpha1.CustomSourceTopic) bool { return topic.Name == "refunds" })
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body, _ := get(t, f.handler, "/api/customer/destination-tables?source=shop-app", admin)
	if status != 200 {
		t.Fatalf("the picker = %d %s", status, body)
	}
	var got []string
	for _, table := range decode[api.DestinationTableList](t, body).Tables {
		line := table.Schema + "|" + table.Name + " " + table.WarehouseTable
		if table.SharesWarehouseTableWith != nil {
			line += ", as " + strings.Join(*table.SharesWarehouseTableWith, " ")
		}
		if !table.Available {
			line += ": " + *table.Reason
		}
		got = append(got, line)
	}
	want := []string{
		"|orders ORDERS",
		"|orders.v2 ORDERS_V2, as orders-v2",
		"|orders-v2 ORDERS_V2, as orders.v2",
		"|_changeport_x _CHANGEPORT_X: Names starting with _CHANGEPORT_ are Changeport's own.",
		"|refunds REFUNDS: It has not joined the source yet; the source's page says why.",
	}
	if !slices.Equal(got, want) {
		t.Errorf("the picker\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestAdminsCreateDestinationsOfCustomSources(t *testing.T) {
	f := newFixture(t)
	f.customSources.addShop("orders", "orders.v2")
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations", admin, newShopDestination)
	if status != 201 {
		t.Fatalf("creating a destination of a custom source = %d %s", status, body)
	}
	created := decode[api.Destination](t, body)
	if created.Source != "shop-app" || created.SourceKind != api.SourceKindCustom || len(created.Tables) != 2 ||
		created.Tables[1].Schema != "" || created.Tables[1].Name != "orders.v2" || *created.Tables[1].WarehouseTable != "ORDERS_V2" {
		t.Errorf("created %+v, tables %+v", created, created.Tables)
	}
	stored := f.destinations.destinations["acme"][0].Spec
	if stored.Source != "" || stored.CustomSource != "shop-app" || !slices.Equal(stored.Topics, []string{"orders", "orders.v2"}) || stored.Tables != nil {
		t.Errorf("stored %+v", stored)
	}
	if !strings.Contains(f.log.String(), `"msg":"destination created","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","destination":"shop-lake","source":"shop-app","source_kind":"custom"`) {
		t.Errorf("no audit line for the creation in %s", f.log.String())
	}
}

func TestCreatingADestinationOfACustomSourceSaysWhatIsWrong(t *testing.T) {
	f := newFixture(t)
	shop := f.customSources.addShop("orders", "orders.v2", "refunds")
	shop.Status.Topics = shop.Status.Topics[:2]
	f.sources.addApp("public.orders")
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	with := func(old, replacement string) string { return strings.Replace(newShopDestination, old, replacement, 1) }
	tests := []struct {
		name, body string
		status     int
		field      string
		want       string
	}{
		{"tables", with(`"topics":["orders","orders.v2"]`, `"tables":[{"schema":"public","name":"orders"}]`), 400, "tables", "The source shop-app is a custom source, whose destinations deliver topics, not tables."},
		{"no topics", with(`,"topics":["orders","orders.v2"]`, ``), 400, "topics", "Choose at least one topic."},
		{"no topic", with(`["orders","orders.v2"]`, `[]`), 400, "topics", "Choose at least one topic."},
		{"a topic twice", with(`["orders","orders.v2"]`, `["orders","orders"]`), 400, "topics", "Choose each topic once; orders is there twice."},
		{"a topic not written", with(`"orders.v2"`, `"payments"`), 400, "topics", "payments: the source shop-app does not write it; add it to the source first."},
		{"a topic yet to join", with(`"orders.v2"`, `"refunds"`), 400, "topics", "refunds: it has not joined the source shop-app yet; the source's page says why."},
		{"topics of a Postgres source", with(`"source":"shop-app"`, `"source":"app"`), 400, "topics", "The source app is a Postgres source, whose destinations deliver tables, not topics."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations", admin, tt.body)
			p := decode[api.Problem](t, body)
			if status != tt.status || p.Field == nil || *p.Field != tt.field || p.Detail == nil || *p.Detail != tt.want {
				t.Errorf("= %d %s, want %d about %s: %s", status, body, tt.status, tt.field, tt.want)
			}
		})
	}
	if len(f.destinations.destinations["acme"]) != 0 {
		t.Errorf("refused destinations were created: %+v", f.destinations.destinations["acme"])
	}
}

// A topic that left its source, or is joining it again, may stay in its
// destination, which lands it once it joins; it may not be added while it
// has not joined.
func TestAdminsChangeACustomDestinationsTopics(t *testing.T) {
	f := newFixture(t)
	shop := f.customSources.addShop("orders", "orders.v2", "refunds")
	shop.Status.Topics = shop.Status.Topics[1:2]
	f.destinations.addShopLake("orders")
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	path := "/api/customer/destinations/shop-lake"
	if status, body := send(t, f.handler, http.MethodPatch, path, admin, `{"topics":["orders","refunds"]}`); status != 400 ||
		!strings.Contains(body, "refunds: it has not joined the source shop-app yet") {
		t.Errorf("adding a topic yet to join = %d %s, want 400", status, body)
	}
	if status, body := send(t, f.handler, http.MethodPatch, path, admin, `{"tables":[{"schema":"public","name":"orders"}]}`); status != 400 ||
		!strings.Contains(body, "deliver topics, not tables") {
		t.Errorf("giving a custom destination tables = %d %s, want 400", status, body)
	}
	status, body := send(t, f.handler, http.MethodPatch, path, admin, `{"topics":["orders","orders.v2"]}`)
	if status != 200 || !slices.Equal(f.destinations.destinations["acme"][0].Spec.Topics, []string{"orders", "orders.v2"}) {
		t.Errorf("keeping a topic joining again, adding a joined one = %d %s", status, body)
	}
}

// stopAt stops the destination's table of the topic at a message.
func stopAt(destination *v1alpha1.SnowflakeDestination, topic string, partition int32, offset int64) {
	destination.Status.Tables = append(destination.Status.Tables, v1alpha1.DestinationTableStatus{
		Name: topic, WarehouseTable: "ORDERS", State: v1alpha1.TableStopped,
		Message:   "The message at partition 1, offset 7 has a key that is not Avro in Confluent's wire format.",
		StoppedAt: &v1alpha1.MessagePlace{Topic: topic, TopicID: "0123456789abcdef0123456789abcdef", Partition: partition, Offset: offset},
	})
}

func TestAdminsSkipTheMessageATopicStoppedAt(t *testing.T) {
	f := newFixture(t)
	f.customSources.addShop("orders", "refunds")
	lake := f.destinations.addShopLake("orders", "refunds")
	stopAt(lake, "orders", 1, 7)
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	path := "/api/customer/destinations/shop-lake/skips"

	_, body, _ := get(t, f.handler, "/api/customer/destinations/shop-lake", member)
	tables := decode[api.Destination](t, body).Tables
	if orders := tables[0]; !orders.Skippable || orders.StoppedAt == nil || orders.StoppedAt.Partition != 1 || orders.StoppedAt.Offset != 7 || tables[1].Skippable {
		t.Errorf("the tables %+v, want orders skippable at partition 1, offset 7", tables)
	}
	if status, body := send(t, f.handler, http.MethodPost, path, member, `{"topic":"orders","partition":1,"offset":7}`); status != 403 {
		t.Errorf("a member skipping = %d %s, want 403", status, body)
	}
	for _, tt := range []struct{ body, want string }{
		{`{"topic":"orders","partition":1,"offset":8}`, "does not stop at partition 1, offset 8 now"},
		{`{"topic":"refunds","partition":0,"offset":0}`, "does not stop at partition 0, offset 0 now"},
		{`{"topic":"payments","partition":1,"offset":7}`, "The destination does not deliver topic payments."},
	} {
		if status, body := send(t, f.handler, http.MethodPost, path, admin, tt.body); status < 400 || !strings.Contains(body, tt.want) {
			t.Errorf("skipping %s = %d %s, want %q", tt.body, status, body, tt.want)
		}
	}
	if skips := f.destinations.destinations["acme"][0].Spec.Skips; skips != nil {
		t.Fatalf("refused skips were recorded: %+v", skips)
	}

	// Its status changed meanwhile, as the sink reported, and the skip is
	// made again.
	f.destinations.changed = 1
	status, body := send(t, f.handler, http.MethodPost, path, admin, `{"topic":"orders","partition":1,"offset":7}`)
	if status != 200 {
		t.Fatalf("skipping = %d %s", status, body)
	}
	want := []v1alpha1.MessagePlace{{Topic: "orders", TopicID: "0123456789abcdef0123456789abcdef", Partition: 1, Offset: 7}}
	if skips := f.destinations.destinations["acme"][0].Spec.Skips; !slices.Equal(skips, want) {
		t.Errorf("skips %+v, want %+v", skips, want)
	}
	if !strings.Contains(f.log.String(), `"msg":"message skipped","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","destination":"shop-lake","topic":"orders","topic_id":"0123456789abcdef0123456789abcdef","partition":1,"offset":7`) {
		t.Errorf("no audit line for the skip in %s", f.log.String())
	}
	// Until the sink resumes the table, it may be skipped again, which
	// records it once.
	if status, body := send(t, f.handler, http.MethodPost, path, admin, `{"topic":"orders","partition":1,"offset":7}`); status != 200 ||
		len(f.destinations.destinations["acme"][0].Spec.Skips) != 1 {
		t.Errorf("skipping again = %d %s, skips %+v", status, body, f.destinations.destinations["acme"][0].Spec.Skips)
	}
}

// Skips of topics neither the destination nor its source has any more go:
// such a topic lands only what was written after it joined again. The
// destination keeps at most as many as its resource allows.
func TestADestinationKeepsTheSkipsOfItsTopics(t *testing.T) {
	f := newFixture(t)
	f.customSources.addShop("orders", "refunds")
	lake := f.destinations.addShopLake("orders")
	stopAt(lake, "orders", 0, 5000)
	refunds := v1alpha1.MessagePlace{Topic: "refunds", TopicID: "0123456789abcdef0123456789abcdef", Partition: 0, Offset: 2}
	lake.Spec.Skips = []v1alpha1.MessagePlace{{Topic: "gone", TopicID: "0123456789abcdef0123456789abcdef", Partition: 0, Offset: 1}, refunds}
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	path := "/api/customer/destinations/shop-lake/skips"
	want := []v1alpha1.MessagePlace{refunds, {Topic: "orders", TopicID: "0123456789abcdef0123456789abcdef", Partition: 0, Offset: 5000}}
	if status, body := send(t, f.handler, http.MethodPost, path, admin, `{"topic":"orders","partition":0,"offset":5000}`); status != 200 ||
		!slices.Equal(f.destinations.destinations["acme"][0].Spec.Skips, want) {
		t.Errorf("skipping = %d %s, skips %+v, want %+v", status, body, f.destinations.destinations["acme"][0].Spec.Skips, want)
	}

	stored := &f.destinations.destinations["acme"][0]
	stored.Spec.Skips = nil
	for offset := range int64(maxSkips) {
		stored.Spec.Skips = append(stored.Spec.Skips, v1alpha1.MessagePlace{Topic: "orders", TopicID: "0123456789abcdef0123456789abcdef", Offset: offset})
	}
	_, body, _ := get(t, f.handler, "/api/customer/destinations/shop-lake", admin)
	if orders := decode[api.Destination](t, body).Tables[0]; orders.Skippable || orders.StoppedAt == nil {
		t.Errorf("orders at the most skips %+v, want stopped and not skippable", orders)
	}
	status, body := send(t, f.handler, http.MethodPost, path, admin, `{"topic":"orders","partition":0,"offset":5000}`)
	if status != 409 || !strings.Contains(body, "skipped 1000 messages, the most it keeps") {
		t.Errorf("skipping the 1001st message = %d %s, want 409", status, body)
	}
}

// A resync's copy of a topic waits at a message that breaks the rules as
// its table would stop there, and an admin skips it alike, while it waits.
func TestAdminsSkipTheMessageAResyncsCopyWaitsAt(t *testing.T) {
	f := newFixture(t)
	f.customSources.addShop("orders")
	lake := f.destinations.addShopLake("orders")
	at := v1alpha1.MessagePlace{Topic: "orders", TopicID: "0123456789abcdef0123456789abcdef", Partition: 2, Offset: 3}
	lake.Status.Tables = []v1alpha1.DestinationTableStatus{{
		Name: "orders", WarehouseTable: "ORDERS", State: v1alpha1.TableMerging,
		Resync: &v1alpha1.TableResync{
			RequestedAt: "2026-12-22T10:00:00Z", Attempt: "a1", State: v1alpha1.ResyncCopying, StoppedAt: &at,
			Message: "The message at partition 2, offset 3 has a value that is not Avro in Confluent's wire format.",
		},
	}}
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	_, body, _ := get(t, f.handler, "/api/customer/destinations/shop-lake", admin)
	orders := decode[api.Destination](t, body).Tables[0]
	if !orders.Skippable || orders.StoppedAt != nil || orders.Resync == nil || orders.Resync.StoppedAt == nil ||
		*orders.Resync.StoppedAt != (api.MessagePlace{Partition: 2, Offset: 3}) {
		t.Fatalf("orders %+v, want its resync's copy skippable at partition 2, offset 3", orders)
	}
	path := "/api/customer/destinations/shop-lake/skips"
	if status, body := send(t, f.handler, http.MethodPost, path, admin, `{"topic":"orders","partition":2,"offset":3}`); status != 200 ||
		!slices.Equal(f.destinations.destinations["acme"][0].Spec.Skips, []v1alpha1.MessagePlace{at}) {
		t.Errorf("skipping = %d %s, skips %+v", status, body, f.destinations.destinations["acme"][0].Spec.Skips)
	}

	// A copy that no longer waits, its resync over or replaced by one asked
	// for since, has nothing to skip.
	stored := &f.destinations.destinations["acme"][0]
	for _, over := range []func(){
		func() {
			stored.Annotations = map[string]string{v1alpha1.ResyncRequestAnnotation: `{"orders":"2026-12-22T11:00:00Z"}`}
		},
		func() { stored.Annotations, stored.Status.Tables[0].Resync.State = nil, v1alpha1.ResyncFailed },
	} {
		stored.Spec.Skips = nil
		over()
		_, body, _ = get(t, f.handler, "/api/customer/destinations/shop-lake", admin)
		if orders := decode[api.Destination](t, body).Tables[0]; orders.Skippable || orders.Resync.StoppedAt != nil {
			t.Errorf("orders with its resync %+v, want nothing to skip", orders.Resync)
		}
		if status, body := send(t, f.handler, http.MethodPost, path, admin, `{"topic":"orders","partition":2,"offset":3}`); status != 409 {
			t.Errorf("skipping where the copy no longer waits = %d %s, want 409", status, body)
		}
	}
}

func TestAPostgresDestinationSkipsNoMessages(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders")
	warehouse := f.destinations.addWarehouse("public.orders")
	warehouse.Status.Tables = []v1alpha1.DestinationTableStatus{{
		Schema: "public", Name: "orders", State: v1alpha1.TableStopped,
		StoppedAt: &v1alpha1.MessagePlace{Topic: "app.public.orders", TopicID: "0123456789abcdef0123456789abcdef", Offset: 3},
	}}
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	_, body, _ := get(t, f.handler, "/api/customer/destinations/warehouse", admin)
	if tables := decode[api.Destination](t, body).Tables; tables[0].Skippable {
		t.Errorf("a Postgres table is skippable: %+v", tables[0])
	}
	if status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations/warehouse/skips", admin, `{"topic":"app.public.orders","partition":0,"offset":3}`); status != 400 ||
		!strings.Contains(body, "Only a custom source's topics skip messages") {
		t.Errorf("skipping a Postgres table's message = %d %s, want 400", status, body)
	}
}

func TestAdminsResyncATopic(t *testing.T) {
	f := newFixture(t)
	shop := f.customSources.addShop("orders", "refunds")
	shop.Status.Topics = shop.Status.Topics[:1]
	lake := f.destinations.addShopLake("orders", "refunds")
	lake.Status.Tables = []v1alpha1.DestinationTableStatus{{Name: "refunds", State: v1alpha1.TableRefused, Message: "Topic refunds is joining the source shop-app again, so it stopped until it does."}}
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	path := "/api/customer/destinations/shop-lake/resyncs"
	if status, body := send(t, f.handler, http.MethodPost, path, admin, `{"schema":"","name":"refunds"}`); status != 400 ||
		!strings.Contains(body, "Topic refunds has not joined the source shop-app yet") {
		t.Errorf("resyncing a topic joining again = %d %s, want 400", status, body)
	}
	status, body := send(t, f.handler, http.MethodPost, path, admin, `{"schema":"","name":"orders"}`)
	destination := decode[api.Destination](t, body)
	if status != 202 || destination.Tables[0].Resync == nil || destination.Tables[0].Resync.State != api.TableResyncStateRequested || destination.Tables[1].Resyncable {
		t.Errorf("resyncing a topic = %d %s", status, body)
	}
	if got := f.destinations.destinations["acme"][0].Annotations[v1alpha1.ResyncRequestAnnotation]; !strings.HasPrefix(got, `{"orders":"`) {
		t.Errorf("the request %s", got)
	}
}

// More partitions would move a landed topic's keys, so the console keeps
// its count; its retention may change.
func TestALandedTopicKeepsItsPartitions(t *testing.T) {
	f := newFixture(t)
	f.customSources.addShop("orders")
	f.destinations.addShopLake("orders")
	f.clusters.topics["acme"] = []topics.Topic{{Name: "orders", Partitions: 3, ReplicationFactor: 1, Configs: map[string]string{"retention.ms": "604800000"}}}
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body := send(t, f.handler, http.MethodPatch, "/api/customer/topics/orders", admin, `{"partitions":6}`)
	if status != 409 || !strings.Contains(body, "The destination shop-lake lands topic orders") || !strings.Contains(body, `"field":"partitions"`) {
		t.Errorf("adding partitions to a landed topic = %d %s, want 409", status, body)
	}
	if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/topics/orders", admin, `{"retentionMs":3600000}`); status != 200 {
		t.Errorf("changing a landed topic's retention = %d %s, want 200", status, body)
	}
	// A deleted destination lands nothing.
	f.destinations.destinations["acme"][0].DeletionTimestamp = &metav1.Time{}
	if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/topics/orders", admin, `{"partitions":6}`); status != 200 {
		t.Errorf("adding partitions once the destination is deleted = %d %s, want 200", status, body)
	}
}
