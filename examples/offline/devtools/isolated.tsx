import { type ReactNode, useState } from "react";
import { createPortal } from "react-dom";
import css from "./devtools.css?inline";

/** Keeps the page's styles out of a panel, and the panel's out of the page. */
export function Isolated({ children }: { children: ReactNode }) {
  const [shadow, setShadow] = useState<ShadowRoot>();
  return (
    // What a shadow root lets through is what it inherits, and `all` resets that.
    <div style={{ all: "initial", display: "block", height: "100%" }} ref={(host) => void (host && setShadow(host.shadowRoot ?? host.attachShadow({ mode: "open" })))}>
      {shadow && createPortal(<><style>{css}</style>{children}</>, shadow)}
    </div>
  );
}
