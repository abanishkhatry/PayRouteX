import { Link } from "react-router";

export function NotFoundPage() {
  return (
    <>
      <h1 className="text-2xl font-semibold tracking-tight">Page not found</h1>
      <Link to="/" className="mt-3 inline-block text-primary underline">
        Back to Global Coffee
      </Link>
    </>
  );
}
