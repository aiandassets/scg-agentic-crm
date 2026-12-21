import {
  ListBase,
  useListContext,
  type RaRecord,
  type SortPayload,
} from "ra-core";

type ColumnSpec = {
  key: string;
  label: string;
  format?: (val: unknown) => string;
};

function fmtVal(val: unknown): string {
  if (val === null || val === undefined || val === "") return "—";
  if (Array.isArray(val)) return val.length ? val.join(", ") : "—";
  if (typeof val === "boolean") return val ? "Yes" : "No";
  if (typeof val === "object") return JSON.stringify(val);
  return String(val);
}

function fmtUsd(val: unknown): string {
  const n = Number(val ?? 0);
  return `$${(n / 100).toFixed(2)}`;
}

function fmtDate(val: unknown): string {
  if (!val) return "—";
  const d = new Date(String(val));
  return Number.isNaN(d.getTime()) ? String(val) : d.toLocaleString();
}

function makeTableList(
  title: string,
  columns: ColumnSpec[],
  defaultSort: SortPayload = { field: "created_at", order: "DESC" },
) {
  const Inner = () => {
    const {
      data = [],
      total = 0,
      isPending,
      page,
      perPage,
      setPage,
      setFilters,
      filterValues,
    } = useListContext<RaRecord>();
    const totalPages = Math.max(1, Math.ceil(total / perPage));

    return (
      <div className="space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h1 className="text-xl font-semibold">{title}</h1>
            <p className="text-xs text-muted-foreground">
              {total} records in PostgreSQL
            </p>
          </div>
          <input
            type="search"
            placeholder={`Search ${title.toLowerCase()}…`}
            defaultValue={String(
              (filterValues as Record<string, unknown>)?.q ?? "",
            )}
            onChange={(e) =>
              setFilters({ ...(filterValues ?? {}), q: e.target.value })
            }
            className="h-9 w-64 rounded-md border border-input bg-background px-3 text-sm"
          />
        </div>

        <div className="rounded-lg border border-border bg-card overflow-x-auto">
          <table className="w-full text-sm">
            <thead className="bg-muted/40 text-xs text-muted-foreground">
              <tr>
                {columns.map((c) => (
                  <th
                    key={c.key}
                    className="text-left px-3 py-2 font-medium whitespace-nowrap"
                  >
                    {c.label}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody className="divide-y divide-border">
              {isPending ? (
                <tr>
                  <td
                    colSpan={columns.length}
                    className="px-3 py-6 text-center text-xs text-muted-foreground"
                  >
                    Loading…
                  </td>
                </tr>
              ) : data.length === 0 ? (
                <tr>
                  <td
                    colSpan={columns.length}
                    className="px-3 py-6 text-center text-xs text-muted-foreground"
                  >
                    No matching records.
                  </td>
                </tr>
              ) : (
                data.map((row) => (
                  <tr key={String(row.id)} className="hover:bg-muted/30">
                    {columns.map((c) => (
                      <td
                        key={c.key}
                        className="px-3 py-2 text-xs max-w-xs truncate"
                      >
                        {c.format ? c.format(row[c.key]) : fmtVal(row[c.key])}
                      </td>
                    ))}
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>

        {totalPages > 1 && (
          <div className="flex items-center justify-end gap-2 text-xs">
            <button
              disabled={page <= 1}
              onClick={() => setPage(page - 1)}
              className="px-3 py-1 rounded border border-border disabled:opacity-40"
            >
              Prev
            </button>
            <span className="text-muted-foreground">
              Page {page} / {totalPages}
            </span>
            <button
              disabled={page >= totalPages}
              onClick={() => setPage(page + 1)}
              className="px-3 py-1 rounded border border-border disabled:opacity-40"
            >
              Next
            </button>
          </div>
        )}
      </div>
    );
  };
  return function GenericResourceList() {
    return (
      <ListBase perPage={25} sort={defaultSort}>
        <Inner />
      </ListBase>
    );
  };
}

export const ContactsList = makeTableList("Contacts", [
  { key: "email", label: "Email" },
  { key: "lifecycle_status", label: "Status" },
  { key: "name", label: "Name" },
  { key: "company", label: "Company" },
  { key: "role", label: "Role" },
  { key: "why_motivation", label: "Why" },
  { key: "zip_code", label: "ZIP" },
  { key: "first_video_id", label: "First Video" },
  { key: "owned_products", label: "Owned" },
  { key: "tags", label: "Tags" },
  { key: "unsubscribed", label: "Unsub" },
  { key: "created_at", label: "Created", format: fmtDate },
]);

export const DealsList = makeTableList("Deals", [
  { key: "id", label: "ID" },
  { key: "contact_id", label: "Contact" },
  { key: "pipeline", label: "Pipeline" },
  { key: "stage", label: "Stage" },
  { key: "package_codes", label: "Packages" },
  { key: "value_cents", label: "Setup Value", format: fmtUsd },
  { key: "recurring_cents", label: "Monthly", format: fmtUsd },
  { key: "source_video_id", label: "Video ID" },
  { key: "created_at", label: "Created", format: fmtDate },
]);

export const OrdersList = makeTableList("Orders", [
  { key: "stripe_session_id", label: "Session" },
  { key: "email", label: "Email" },
  { key: "product_keys", label: "Products" },
  { key: "amount_cents", label: "Amount", format: fmtUsd },
  { key: "status", label: "Status" },
  { key: "mode", label: "Mode" },
  { key: "video_id", label: "Video ID" },
  { key: "created_at", label: "Created", format: fmtDate },
]);

export const EventsList = makeTableList("Events", [
  { key: "event_id", label: "Event ID" },
  { key: "event_type", label: "Type" },
  { key: "source", label: "Source" },
  { key: "contact_email", label: "Email" },
  { key: "created_at", label: "Created", format: fmtDate },
]);

export const EmailDeliveriesList = makeTableList("Email Deliveries", [
  { key: "email", label: "Email" },
  { key: "lane", label: "Lane" },
  { key: "step_id", label: "Step" },
  { key: "variant_id", label: "Variant" },
  { key: "subject", label: "Subject" },
  { key: "status", label: "Status" },
  { key: "retry_count", label: "Retries" },
  { key: "sent_at", label: "Sent", format: fmtDate },
]);

export const AbVariantsList = makeTableList(
  "A/B Variants",
  [
    { key: "lane", label: "Lane" },
    { key: "step_id", label: "Step" },
    { key: "variant_id", label: "Variant" },
    { key: "subject", label: "Subject" },
    { key: "sends", label: "Sends" },
    { key: "opens", label: "Opens" },
    { key: "clicks", label: "Clicks" },
    { key: "conversions", label: "Conv" },
    { key: "revenue_cents", label: "Revenue", format: fmtUsd },
  ],
  { field: "lane", order: "ASC" },
);
