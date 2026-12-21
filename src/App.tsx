import { Resource } from "ra-core";
import { Admin } from "@/components/admin/admin";
import { localAuthProvider } from "@/providers/localPg/authProvider";
import { localPgDataProvider } from "@/providers/localPg/dataProvider";
import { RevenueDashboard } from "@/providers/localPg/RevenueDashboard";
import { ScgLayout } from "@/providers/localPg/ScgLayout";
import {
  AbVariantsList,
  ContactsList,
  DealsList,
  EmailDeliveriesList,
  EventsList,
  OrdersList,
} from "@/providers/localPg/Resources";

/**
 * SCG Agentic CRM — Forked from marmelab/atomic-crm (MIT License).
 * Powered by local PostgreSQL 17 REST API (/v1/ra/*) over Tailscale serve.
 */
const App = () => (
  <Admin
    title="SCG Agentic CRM"
    dataProvider={localPgDataProvider}
    authProvider={localAuthProvider}
    layout={ScgLayout}
    dashboard={RevenueDashboard}
    disableTelemetry
  >
    <Resource name="contacts" list={ContactsList} />
    <Resource name="deals" list={DealsList} />
    <Resource name="orders" list={OrdersList} />
    <Resource name="email_deliveries" list={EmailDeliveriesList} />
    <Resource name="ab_variants" list={AbVariantsList} />
    <Resource name="events" list={EventsList} />
  </Admin>
);

export default App;
