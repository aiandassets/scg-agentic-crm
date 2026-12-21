import { useEffect, useState } from "react";
import {
  AlertTriangle,
  CheckCircle2,
  DollarSign,
  Mail,
  ShoppingBag,
  Users,
} from "lucide-react";

type AbVariant = {
  lane: string;
  step_id: string;
  variant_id: string;
  subject: string;
  sends: number;
  opens: number;
  clicks: number;
  conversions: number;
  revenue_cents: number;
};

type FunnelHealth = {
  ok: boolean;
  contacts: number;
  suppressed_contacts: number;
  deals: number;
  events: number;
  paid_orders: number;
  open_orders: number;
  total_revenue_usd: number;
  emails_sent: number;
  emails_retry: number;
  emails_bounced: number;
  emails_opened: number;
  emails_clicked: number;
  dlq_open: number;
  ab_variants: AbVariant[];
};

type VideoRow = {
  video_id: string;
  contacts_count: number;
  paid_orders: number;
  revenue_cents: number;
  revenue_usd: number;
};

export const RevenueDashboard = () => {
  const [health, setHealth] = useState<FunnelHealth | null>(null);
  const [videos, setVideos] = useState<VideoRow[]>([]);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    Promise.all([
      fetch("/v1/analytics/funnel-health").then((r) => r.json()),
      fetch("/v1/analytics/revenue-by-video").then((r) => r.json()),
    ])
      .then(([h, v]) => {
        if (!active) return;
        setHealth(h as FunnelHealth);
        setVideos((v as { rows?: VideoRow[] }).rows ?? []);
      })
      .catch((err) => {
        if (!active) return;
        setError(String(err));
      });
    return () => {
      active = false;
    };
  }, []);

  if (error) {
    return (
      <div className="rounded-lg border border-destructive/40 bg-destructive/10 p-4 text-sm">
        Failed to load CRM metrics: {error}
      </div>
    );
  }

  if (!health) {
    return (
      <div className="text-sm text-muted-foreground">
        Loading live PostgreSQL metrics…
      </div>
    );
  }

  const cards = [
    {
      label: "Paid Revenue",
      value: `$${health.total_revenue_usd.toLocaleString(undefined, { minimumFractionDigits: 2 })}`,
      sub: `${health.paid_orders} paid · ${health.open_orders} open checkouts`,
      icon: DollarSign,
    },
    {
      label: "Contacts",
      value: String(health.contacts),
      sub: `${health.suppressed_contacts} suppressed`,
      icon: Users,
    },
    {
      label: "Deals / Pipeline",
      value: String(health.deals),
      sub: `${health.events} logged events`,
      icon: ShoppingBag,
    },
    {
      label: "Email Engine",
      value: `${health.emails_sent} sent`,
      sub: `${health.emails_opened} open · ${health.emails_clicked} click · ${health.emails_retry} retry`,
      icon: Mail,
    },
  ];

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight">
            Revenue &amp; Video ROI
          </h1>
          <p className="text-sm text-muted-foreground">
            First-touch YouTube attribution, Stripe revenue, and 3-lane Resend
            A/B optimization.
          </p>
        </div>
        <div
          className={`inline-flex items-center gap-1.5 rounded-full px-3 py-1 text-xs font-medium border ${
            health.dlq_open === 0
              ? "border-emerald-500/30 bg-emerald-500/10 text-emerald-600 dark:text-emerald-400"
              : "border-amber-500/40 bg-amber-500/10 text-amber-600 dark:text-amber-400"
          }`}
        >
          {health.dlq_open === 0 ? (
            <CheckCircle2 className="w-3.5 h-3.5" />
          ) : (
            <AlertTriangle className="w-3.5 h-3.5" />
          )}
          {health.dlq_open === 0
            ? "DLQ Healthy (0 open)"
            : `${health.dlq_open} DLQ items`}
        </div>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        {cards.map(({ label, value, sub, icon: Icon }) => (
          <div
            key={label}
            className="rounded-lg border border-border bg-card p-4 space-y-1"
          >
            <div className="flex items-center justify-between text-xs font-medium text-muted-foreground">
              <span>{label}</span>
              <Icon className="w-4 h-4 text-amber-500" />
            </div>
            <div className="text-2xl font-bold">{value}</div>
            <div className="text-xs text-muted-foreground">{sub}</div>
          </div>
        ))}
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <section className="rounded-lg border border-border bg-card overflow-hidden">
          <div className="px-4 py-3 border-b border-border flex items-center justify-between">
            <h2 className="text-sm font-semibold">Dollars per YouTube Video</h2>
            <span className="text-xs text-muted-foreground">
              First-touch attribution
            </span>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead className="bg-muted/40 text-xs text-muted-foreground">
                <tr>
                  <th className="text-left px-4 py-2 font-medium">Video ID</th>
                  <th className="text-right px-4 py-2 font-medium">Contacts</th>
                  <th className="text-right px-4 py-2 font-medium">Paid</th>
                  <th className="text-right px-4 py-2 font-medium">Revenue</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border">
                {videos.length === 0 ? (
                  <tr>
                    <td
                      colSpan={4}
                      className="px-4 py-6 text-center text-muted-foreground text-xs"
                    >
                      No attributed videos yet.
                    </td>
                  </tr>
                ) : (
                  videos.slice(0, 15).map((row) => (
                    <tr key={row.video_id}>
                      <td className="px-4 py-2 font-mono text-xs">
                        {row.video_id}
                      </td>
                      <td className="px-4 py-2 text-right">
                        {row.contacts_count}
                      </td>
                      <td className="px-4 py-2 text-right">
                        {row.paid_orders}
                      </td>
                      <td className="px-4 py-2 text-right font-medium">
                        ${row.revenue_usd.toFixed(2)}
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </section>

        <section className="rounded-lg border border-border bg-card overflow-hidden">
          <div className="px-4 py-3 border-b border-border flex items-center justify-between">
            <h2 className="text-sm font-semibold">A/B Subject Variants</h2>
            <span className="text-xs text-muted-foreground">
              Wilson + 90/10 epsilon-greedy
            </span>
          </div>
          <div className="overflow-x-auto max-h-96">
            <table className="w-full text-sm">
              <thead className="bg-muted/40 text-xs text-muted-foreground">
                <tr>
                  <th className="text-left px-3 py-2 font-medium">
                    Lane / Step
                  </th>
                  <th className="text-left px-3 py-2 font-medium">Subject</th>
                  <th className="text-right px-3 py-2 font-medium">Sends</th>
                  <th className="text-right px-3 py-2 font-medium">Conv</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border">
                {health.ab_variants.slice(0, 20).map((v) => (
                  <tr key={`${v.lane}-${v.step_id}-${v.variant_id}`}>
                    <td className="px-3 py-2 font-mono text-xs whitespace-nowrap">
                      {v.lane}/{v.step_id}/{v.variant_id}
                    </td>
                    <td className="px-3 py-2 text-xs truncate max-w-xs">
                      {v.subject}
                    </td>
                    <td className="px-3 py-2 text-right text-xs">{v.sends}</td>
                    <td className="px-3 py-2 text-right text-xs font-medium">
                      {v.conversions}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>
    </div>
  );
};
