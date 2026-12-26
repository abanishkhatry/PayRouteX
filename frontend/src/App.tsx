import { Route, Routes } from "react-router";

import { Layout } from "@/components/Layout";
import { AdminPage } from "@/pages/AdminPage";
import { NotFoundPage } from "@/pages/NotFoundPage";
import { StorefrontPage } from "@/pages/StorefrontPage";

export function App() {
  return (
    <Routes>
      <Route path="/admin" element={<Layout title="PayRouteX Admin" home="/admin" />}>
        <Route index element={<AdminPage />} />
      </Route>
      <Route path="/" element={<Layout title="Global Coffee" home="/" />}>
        <Route index element={<StorefrontPage />} />
        <Route path="*" element={<NotFoundPage />} />
      </Route>
    </Routes>
  );
}
