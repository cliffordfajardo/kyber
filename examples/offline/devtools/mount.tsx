import { TanStackDevtools } from "@tanstack/react-devtools";
import { createRoot } from "react-dom/client";
import { Isolated } from "./isolated.tsx";
import { DatabasePanel, OutboxPanel } from "./panels.tsx";

const root = createRoot(document.body.appendChild(document.createElement("div")));
import.meta.hot?.dispose(() => root.unmount());
root.render(
  <TanStackDevtools
    plugins={[
      { id: "kyber-outbox", name: "Outbox", render: (_, { theme }) => <Isolated><OutboxPanel theme={theme} /></Isolated>, defaultOpen: true },
      { id: "kyber-database", name: "Local database", render: (_, { theme }) => <Isolated><DatabasePanel theme={theme} /></Isolated> },
    ]}
  />,
);
