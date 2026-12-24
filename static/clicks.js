// Aggregate actions only. Never use link text, destinations, titles or query
// strings as event labels. Keep the existing pageview and signup series separate.
(function () {
  "use strict";
  const source = document.currentScript.dataset.source;
  if (!["results", "book", "reviewer", "journal", "subfield", "discover", "symposia", "search"].includes(source)) return;

  function count(action) {
    const path = action + "-" + source;
    try {
      if (window.goatcounter && typeof window.goatcounter.count === "function") {
        window.goatcounter.count({path, title: path, referrer: "", event: true, no_session: true});
      }
    } catch (_) {
      // Analytics must never interfere with navigation or form controls.
    }
  }

  // These controls have their own keyboard activation and stop propagation.
  window.philClicks = {
    alertOpened: () => count("alert-open"),
    titleSearch: () => count("book-search")
  };

  function followLink(event) {
    if (event.defaultPrevented || event.button !== (event.type === "auxclick" ? 1 : 0)) return;
    const a = event.target.closest && event.target.closest("a[href]");
    if (!a || !["http:", "https:"].includes(a.protocol)) return;
    if (a.origin === location.origin) {
      // Ignore jumps to sections of the current book.
      if (a.pathname.startsWith("/book/") && a.pathname !== location.pathname) count("book-details");
      return;
    }
    switch (a.dataset.prLink) {
      case "review": count("review-outbound"); break;
      case "symposium": count("symposium-outbound"); break;
      case "lookup": count("review-lookup"); break;
    }
  }

  // One listener per event, including links inserted by pagination or expansion.
  document.addEventListener("click", followLink);
  document.addEventListener("auxclick", followLink);
})();
