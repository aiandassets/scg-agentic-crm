import { Suspense, type ReactNode } from "react";
import { ErrorBoundary } from "react-error-boundary";
import { Link, useLocation } from "react-router";
import {
  Activity,
  BarChart3,
  DollarSign,
  FlaskConical,
  Mail,
  ShoppingBag,
  Users,
} from "lucide-react";
import { Error } from "@/components/admin/error";
import { Notification } from "@/components/admin/notification";
import { RefreshButton } from "@/components/admin/refresh-button";
import { ThemeModeToggle } from "@/components/admin/theme-mode-toggle";
import { Skeleton } from "@/components/ui/skeleton";

const NAV_ITEMS = [
  { label: "Revenue & ROI", to: "/", icon: BarChart3 },
  { label: "Contacts", to: "/contacts", icon: Users },
  { label: "Deals", to: "/deals", icon: DollarSign },
  { label: "Orders", to: "/orders", icon: ShoppingBag },
  { label: "Deliveries", to: "/email_deliveries", icon: Mail },
  { label: "A/B Tests", to: "/ab_variants", icon: FlaskConical },
  { label: "Events", to: "/events", icon: Activity },
];

export const ScgLayout = ({ children }: { children: ReactNode }) => {
  const location = useLocation();
  return (
    <div className="min-h-screen bg-background text-foreground">
      <header className="border-b border-border bg-card">
        <div className="max-w-screen-2xl mx-auto px-4 h-14 flex items-center justify-between gap-4">
          <div className="flex items-center gap-6 min-w-0">
            <Link
              to="/"
              className="flex items-center gap-2 font-semibold text-base tracking-tight whitespace-nowrap"
            >
              <span className="inline-block w-2.5 h-2.5 rounded-full bg-amber-500" />
              <span>SCG Agentic CRM</span>
            </Link>
            <nav className="flex items-center gap-1 overflow-x-auto">
              {NAV_ITEMS.map(({ label, to, icon: Icon }) => {
                const active =
                  to === "/"
                    ? location.pathname === "/"
                    : location.pathname.startsWith(to);
                return (
                  <Link
                    key={to}
                    to={to}
                    className={`flex items-center gap-1.5 px-3 py-1.5 rounded-md text-sm font-medium whitespace-nowrap transition-colors ${
                      active
                        ? "bg-amber-500/15 text-amber-600 dark:text-amber-400"
                        : "text-muted-foreground hover:text-foreground hover:bg-muted/60"
                    }`}
                  >
                    <Icon className="w-4 h-4" />
                    <span>{label}</span>
                  </Link>
                );
              })}
            </nav>
          </div>
          <div className="flex items-center gap-2 shrink-0">
            <ThemeModeToggle />
            <RefreshButton />
          </div>
        </div>
      </header>
      <main className="max-w-screen-2xl mx-auto px-4 py-6" id="main-content">
        <ErrorBoundary FallbackComponent={Error}>
          <Suspense fallback={<Skeleton className="h-32 w-full rounded-lg" />}>
            {children}
          </Suspense>
        </ErrorBoundary>
      </main>
      <Notification />
    </div>
  );
};
