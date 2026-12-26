import { Link, Outlet } from "react-router";

interface LayoutProps {
  title: string;
  home: string;
}

export function Layout({ title, home }: LayoutProps) {
  return (
    <div className="min-h-screen">
      <header className="border-b bg-card">
        <div className="mx-auto max-w-5xl px-6 py-4">
          <Link to={home} className="text-lg font-semibold text-primary">
            {title}
          </Link>
        </div>
      </header>
      <main className="mx-auto max-w-5xl px-6 py-10">
        <Outlet />
      </main>
    </div>
  );
}
