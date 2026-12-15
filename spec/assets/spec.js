/* ==========================================================================
   shuttle_async — specification page behaviour

   Responsibilities, in order of importance:
     1. Render inline Mermaid diagrams with colours taken from spec.css tokens,
        and re-render them when the OS colour scheme changes.
     2. Degrade readably when the bundled engine is absent: the diagram source
        is still shown, because the normative transition table on the page
        never depends on the picture.
     3. Small reading aids — section anchors, an automatic "on this page"
        index, and highlighting the current page in the sidebar.

   No network access, no module imports, no third-party code beyond the
   vendored bundle. Everything here must work from file://.
   ========================================================================== */

(function () {
  "use strict";

  /* Vendored engine, pinned. Do not upgrade in passing: a diagram may render
     differently under a new major version, which would change what a reviewer
     sees without changing what the specification says.
       version  11.17.2
       source   https://cdn.jsdelivr.net/npm/mermaid@11.17.2/dist/mermaid.min.js
       build    UMD/IIFE (dist/mermaid.min.js) - an ESM build cannot be
                imported from file://, and these pages are opened from disk.
     To update: fetch that exact dist file for the new version, replace the
     vendored copy, then change the version here and in CLAUDE.md. */
  var VENDOR_PATH = "assets/vendor/mermaid.min.js";
  var darkQuery = window.matchMedia
    ? window.matchMedia("(prefers-color-scheme: dark)")
    : null;

  /* ------------------------------------------------------------------------
     Colour tokens
     ------------------------------------------------------------------------ */

  function token(name, fallback) {
    var value = getComputedStyle(document.documentElement)
      .getPropertyValue(name)
      .trim();
    return value || fallback;
  }

  function mermaidTheme() {
    return {
      theme: "base",
      themeVariables: {
        fontFamily: token(
          "--font-sans",
          "Segoe UI, sans-serif"
        ),
        fontSize: "14px",
        background: token("--surface", "#ffffff"),
        mainBkg: token("--surface-2", "#f0f0ed"),
        primaryColor: token("--accent-soft", "#e3ecf5"),
        primaryTextColor: token("--text", "#1b1b19"),
        primaryBorderColor: token("--accent", "#2f5d8a"),
        secondaryColor: token("--surface-3", "#e8e8e4"),
        secondaryTextColor: token("--text", "#1b1b19"),
        secondaryBorderColor: token("--border-strong", "#b9b9b2"),
        tertiaryColor: token("--surface-2", "#f0f0ed"),
        tertiaryTextColor: token("--text", "#1b1b19"),
        tertiaryBorderColor: token("--border", "#dcdcd6"),
        nodeBorder: token("--accent", "#2f5d8a"),
        nodeTextColor: token("--text", "#1b1b19"),
        textColor: token("--text", "#1b1b19"),
        lineColor: token("--border-strong", "#b9b9b2"),
        edgeLabelBackground: token("--surface", "#ffffff"),
        clusterBkg: token("--surface-2", "#f0f0ed"),
        clusterBorder: token("--border", "#dcdcd6"),
        titleColor: token("--text", "#1b1b19"),
        noteBkgColor: token("--status-proposed-bg", "#fdf0d5"),
        noteTextColor: token("--text", "#1b1b19"),
        noteBorderColor: token("--status-proposed", "#8a5b00"),
        actorBkg: token("--surface", "#ffffff"),
        actorBorder: token("--accent", "#2f5d8a"),
        actorTextColor: token("--text", "#1b1b19"),
        actorLineColor: token("--border-strong", "#b9b9b2"),
        signalColor: token("--text", "#1b1b19"),
        signalTextColor: token("--text", "#1b1b19"),
        labelBoxBkgColor: token("--accent-soft", "#e3ecf5"),
        labelBoxBorderColor: token("--accent", "#2f5d8a"),
        labelTextColor: token("--text", "#1b1b19"),
        loopTextColor: token("--text", "#1b1b19"),
        activationBkgColor: token("--accent-soft", "#e3ecf5"),
        activationBorderColor: token("--accent", "#2f5d8a"),
        sequenceNumberColor: token("--surface", "#ffffff"),
        classText: token("--text", "#1b1b19"),
        stateBkg: token("--surface", "#ffffff"),
        stateLabelColor: token("--text", "#1b1b19"),
        compositeBackground: token("--surface-2", "#f0f0ed"),
        compositeTitleBackground: token("--surface-3", "#e8e8e4"),
        compositeBorder: token("--border-strong", "#b9b9b2"),
        transitionLabelColor: token("--muted", "#62625c"),
        errorBkgColor: token("--status-withdrawn-bg", "#f7e2e2"),
        errorTextColor: token("--status-withdrawn", "#7a2f2f")
      },
      flowchart: { curve: "basis", htmlLabels: true, useMaxWidth: true },
      sequence: { useMaxWidth: true, mirrorActors: false },
      state: { useMaxWidth: true },
      class: { useMaxWidth: true }
    };
  }

  /* ------------------------------------------------------------------------
     Diagram rendering
     ------------------------------------------------------------------------ */

  var blocks = [];

  function collectBlocks() {
    blocks = Array.prototype.slice.call(
      document.querySelectorAll("pre.mermaid")
    );
    blocks.forEach(function (block) {
      if (block.dataset.source === undefined) {
        block.dataset.source = block.textContent;
      }
    });
  }

  function showFallback(block, reason) {
    if (block.dataset.fallback === "true") {
      return;
    }
    var wrapper = document.createElement("div");
    wrapper.className = "diagram-fallback";
    wrapper.dataset.fallback = "true";

    var note = document.createElement("p");
    note.innerHTML =
      "<strong>Diagram not rendered.</strong> " +
      (reason || "The Mermaid engine is not available.") +
      " The transition tables and invariants on this page are normative; " +
      "the diagram is a derived view only.";

    var details = document.createElement("details");
    var summary = document.createElement("summary");
    summary.textContent = "Show diagram source";
    var source = document.createElement("pre");
    source.textContent = block.dataset.source;
    details.appendChild(summary);
    details.appendChild(source);

    wrapper.appendChild(note);
    wrapper.appendChild(details);
    block.replaceWith(wrapper);
  }

  function missingEngineHelp() {
    return (
      "Expected the bundled engine at <code>" +
      VENDOR_PATH +
      "</code>. Restore it to render diagrams; nothing else on the page is " +
      "affected."
    );
  }

  function prepareForRerender() {
    blocks.forEach(function (block) {
      if (!block.isConnected || block.dataset.fallback === "true") {
        return;
      }
      block.removeAttribute("data-processed");
      block.innerHTML = "";
      block.textContent = block.dataset.source;
    });
  }

  function renderDiagrams() {
    collectBlocks();

    if (!window.mermaid) {
      blocks.forEach(function (block) {
        showFallback(block, missingEngineHelp());
      });
      if (window.console && console.warn) {
        console.warn(
          "[spec] Mermaid bundle missing at " +
            VENDOR_PATH +
            "; diagrams will not render."
        );
      }
      return Promise.resolve();
    }

    window.mermaid.initialize(
      Object.assign({ startOnLoad: false, securityLevel: "strict" }, mermaidTheme())
    );

    var pending = blocks.filter(function (block) {
      return block.isConnected && block.dataset.fallback !== "true";
    });

    return window.mermaid
      .run({ nodes: pending })
      .then(function () {
        pending.forEach(function (block) {
          block.classList.add("mermaid-rendered");
        });
      })
      .catch(function (error) {
        pending.forEach(function (block) {
          showFallback(block, "Mermaid reported: " + error.message + ".");
        });
        if (window.console && console.error) {
          console.error("[spec] diagram rendering failed", error);
        }
      });
  }

  function rerender() {
    prepareForRerender();
    renderDiagrams();
  }

  /* ------------------------------------------------------------------------
     Reading aids
     ------------------------------------------------------------------------ */

  function slugify(text) {
    return text
      .toLowerCase()
      .replace(/[^\w\s-]/g, "")
      .trim()
      .replace(/\s+/g, "-");
  }

  function addHeadingAnchors() {
    var main = document.querySelector("main");
    if (!main) {
      return;
    }
    Array.prototype.forEach.call(
      main.querySelectorAll("h2, h3"),
      function (heading) {
        if (heading.closest("template")) {
          return;
        }
        if (!heading.id) {
          heading.id = slugify(heading.textContent);
        }
        if (!heading.id) {
          return;
        }
        var anchor = document.createElement("a");
        anchor.className = "anchor";
        anchor.href = "#" + heading.id;
        anchor.textContent = "#";
        anchor.setAttribute("aria-label", "Link to this section");
        heading.appendChild(anchor);
      }
    );
  }

  function buildOnThisPage() {
    var main = document.querySelector("main");
    if (!main || main.querySelector(".on-this-page")) {
      return;
    }

    var headings = Array.prototype.filter.call(
      main.querySelectorAll("h2, h3"),
      function (heading) {
        return heading.id && heading.closest("main") === main;
      }
    );

    if (headings.length < 3) {
      return;
    }

    var nav = document.createElement("nav");
    nav.className = "on-this-page";
    nav.setAttribute("aria-label", "On this page");

    var label = document.createElement("p");
    label.textContent = "On this page";
    nav.appendChild(label);

    var list = document.createElement("ol");
    headings.forEach(function (heading) {
      var item = document.createElement("li");
      var link = document.createElement("a");
      link.href = "#" + heading.id;
      link.textContent = heading.textContent.replace(/#$/, "");
      if (heading.tagName === "H3") {
        item.className = "is-subheading";
      }
      item.appendChild(link);
      list.appendChild(item);
    });
    nav.appendChild(list);

    var firstSection = main.querySelector("h2");
    if (firstSection) {
      firstSection.parentNode.insertBefore(nav, firstSection);
    }
  }

  function markCurrentPage() {
    var here = new URL(window.location.href);
    Array.prototype.forEach.call(
      document.querySelectorAll(".nav a"),
      function (link) {
        var target = new URL(link.getAttribute("href"), here);
        if (target.pathname === here.pathname) {
          link.setAttribute("aria-current", "page");
        }
      }
    );
  }

  /* ------------------------------------------------------------------------
     Boot
     ------------------------------------------------------------------------ */

  function boot() {
    addHeadingAnchors();
    buildOnThisPage();
    markCurrentPage();
    renderDiagrams();

    if (darkQuery) {
      var onChange = function () {
        rerender();
      };
      if (darkQuery.addEventListener) {
        darkQuery.addEventListener("change", onChange);
      } else if (darkQuery.addListener) {
        darkQuery.addListener(onChange);
      }
    }
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", boot);
  } else {
    boot();
  }
})();
