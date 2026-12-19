// forkstep static site progressive enhancements (zero build dependencies)

// 1. Conditional polyfills (only loaded when native API is absent)
if (!Object.hasOwn(HTMLElement.prototype, "popover")) {
  import("https://unpkg.com/@oddbird/popover-polyfill@latest/dist/popover.min.js").catch(() => {});
}

if (!Object.hasOwn(HTMLElement.prototype, "focusGroup")) {
  import("https://unpkg.com/@microsoft/focusgroup-polyfill@latest/dist/index.js")
    .then((mod) => mod.polyfill?.())
    .catch(() => {});
}

// 2. Two-state light/dark theme toggle (matches modern-web-guidance dark-mode-toggle)
(() => {
  const meta = document.querySelector('meta[name="color-scheme"]');
  const toggleBtn = document.querySelector(".theme-toggle");
  if (!meta || !toggleBtn) return;

  const mqDark = window.matchMedia("(prefers-color-scheme: dark)");
  const getSystem = () => (mqDark.matches ? "dark" : "light");

  const getStored = () => {
    try {
      const v = localStorage.getItem("color-scheme");
      return v === "light" || v === "dark" ? v : null;
    } catch {
      return null;
    }
  };

  const applyMeta = (stored) => {
    meta.content = stored ?? "light dark";
  };

  toggleBtn.addEventListener("click", () => {
    const system = getSystem();
    const currentRendered = getStored() ?? system;
    const target = currentRendered === "dark" ? "light" : "dark";
    let nextStored = null;
    if (target !== system) {
      nextStored = target;
      try { localStorage.setItem("color-scheme", target); } catch {}
    } else {
      try { localStorage.removeItem("color-scheme"); } catch {}
    }
    applyMeta(nextStored);
  });

  // Cross-tab sync only — never clear stored value retroactively when OS matches it
  window.addEventListener("storage", (e) => {
    if (e.key === "color-scheme") {
      applyMeta(e.newValue === "light" || e.newValue === "dark" ? e.newValue : null);
    }
  });
})();

// 3. Responsive navbar measurement using ResizeObserver & setAttribute/removeAttribute
(() => {
  const header = document.querySelector(".site-header");
  const inner = header?.querySelector(".header-inner");
  const menu = document.getElementById("site-menu");
  if (!header || !inner || !menu) return;

  let lastHeaderWidth = 0;

  const measure = () => {
    const wasWide = header.classList.contains("is-wide");
    const wasOpen = !wasWide && menu.matches(":popover-open");
    const currentWidth = header.clientWidth;

    // Avoid thrashing while collapsed: only re-check inline fit when header widens
    if (!wasWide && currentWidth <= lastHeaderWidth && lastHeaderWidth > 0) {
      return;
    }
    lastHeaderWidth = currentWidth;

    header.classList.add("is-measuring");
    header.classList.add("is-wide");
    menu.removeAttribute("popover");

    const fits = inner.scrollWidth <= inner.clientWidth + 1;
    if (fits) {
      header.classList.add("is-wide");
      menu.removeAttribute("popover");
    } else {
      header.classList.remove("is-wide");
      menu.setAttribute("popover", "auto");
      if (wasOpen && typeof menu.showPopover === "function") {
        try { menu.showPopover(); } catch {}
      }
    }

    requestAnimationFrame(() => header.classList.remove("is-measuring"));
  };

  const ro = new ResizeObserver(measure);
  ro.observe(header);
  ro.observe(menu);
  if (document.fonts?.ready) {
    document.fonts.ready.then(measure);
  }
  measure();
})();

// 4. Accessible tabs (focusgroup + hidden="until-found" + beforematch + edge fade fallback)
(() => {
  document.querySelectorAll(".tabs-frame").forEach((frame) => {
    const tablist = frame.querySelector(".tablist");
    const tabs = Array.from(frame.querySelectorAll('.tablist > button[role="tab"], .tablist > button'));
    const panels = Array.from(frame.querySelectorAll('[role="tabpanel"]'));
    if (!tablist || !tabs.length || !panels.length) return;

    const selectTab = (targetTab, scrollIntoView = true) => {
      const targetIdx = tabs.indexOf(targetTab);
      if (targetIdx === -1) return;

      tabs.forEach((tab, idx) => {
        const selected = idx === targetIdx;
        tab.setAttribute("aria-selected", String(selected));
        tab.toggleAttribute("focusgroupstart", selected);
      });

      panels.forEach((panel, idx) => {
        const selected = idx === targetIdx;
        if (selected) {
          panel.removeAttribute("hidden");
          panel.setAttribute("tabindex", "0");
        } else {
          panel.hidden = "until-found";
          panel.removeAttribute("tabindex");
        }
      });

      if (scrollIntoView) {
        targetTab.scrollIntoView({ block: "nearest", inline: "nearest", container: "nearest" });
      }
    };

    tabs.forEach((tab) => {
      tab.addEventListener("click", () => selectTab(tab));
      tab.addEventListener("focus", () => selectTab(tab));
      tab.addEventListener("keydown", (e) => {
        // Fallback keyboard arrows if focusgroup isn't supported yet
        if (Object.hasOwn(HTMLElement.prototype, "focusGroup")) return;
        const idx = tabs.indexOf(tab);
        if (e.key === "ArrowRight") {
          e.preventDefault();
          tabs[(idx + 1) % tabs.length].focus();
        } else if (e.key === "ArrowLeft") {
          e.preventDefault();
          tabs[(idx - 1 + tabs.length) % tabs.length].focus();
        } else if (e.key === "Home") {
          e.preventDefault();
          tabs[0].focus();
        } else if (e.key === "End") {
          e.preventDefault();
          tabs[tabs.length - 1].focus();
        }
      });
    });

    // Find-in-page sync for hidden="until-found"
    panels.forEach((panel, idx) => {
      panel.addEventListener("beforematch", () => {
        if (tabs[idx]) selectTab(tabs[idx], true);
      });
    });

    // Fallback fade indicator for browsers without scroll-driven animations
    if (!CSS.supports("animation-timeline", "scroll()")) {
      const [first, last] = [tabs[0], tabs[tabs.length - 1]];
      const io = new IntersectionObserver(
        (entries) => {
          for (const { target, intersectionRatio } of entries) {
            tablist.classList.toggle(target === first ? "more-start" : "more-end", intersectionRatio < 1);
          }
        },
        { root: tablist, threshold: 1, rootMargin: "1px" }
      );
      io.observe(first);
      io.observe(last);
    }
  });
})();

// 5. Copy buttons for code blocks
document.querySelectorAll("[data-copy]").forEach((btn) => {
  btn.addEventListener("click", async () => {
    const block = btn.closest(".code-block");
    const code = block?.querySelector("pre code")?.textContent ?? "";
    if (!code) return;
    try {
      await navigator.clipboard.writeText(code);
      const prev = btn.textContent;
      btn.textContent = "Copied";
      setTimeout(() => { btn.textContent = prev; }, 1400);
    } catch {
      btn.textContent = "Select & Copy";
      setTimeout(() => { btn.textContent = "Copy"; }, 1400);
    }
  });
});

// 6. Docs scrollspy (scroll-target-group + IntersectionObserver fallback)
(() => {
  const toc = document.querySelector(".docs-toc");
  if (!toc) return;
  const links = Array.from(toc.querySelectorAll('a[href^="#"]'));
  const sections = links
    .map((a) => document.getElementById(a.getAttribute("href").slice(1)))
    .filter(Boolean);
  if (!sections.length) return;

  if (CSS.supports("scroll-target-group: auto")) {
    const syncAriaCurrent = () => {
      const current = toc.querySelector("a:target-current");
      links.forEach((link) => {
        link.setAttribute("aria-current", link === current ? "true" : "false");
      });
    };
    syncAriaCurrent();
    document.addEventListener("scrollend", syncAriaCurrent);
  } else {
    const observer = new IntersectionObserver(
      (entries) => {
        entries.forEach((entry) => {
          if (entry.isIntersecting) {
            const id = entry.target.getAttribute("id");
            links.forEach((link) => {
              const active = link.getAttribute("href") === `#${id}`;
              link.classList.toggle("target-current", active);
              link.setAttribute("aria-current", String(active));
            });
          }
        });
      },
      { rootMargin: "-45% 0px -45% 0px", threshold: 0 }
    );
    sections.forEach((s) => observer.observe(s));
  }
})();

// 7. Scroll progress fallback for browsers without animation-timeline: scroll()
(() => {
  const bar = document.querySelector(".scroll-progress");
  if (!bar || CSS.supports("animation-timeline", "scroll()")) return;
  const update = () => {
    const scrollable = document.documentElement.scrollHeight - window.innerHeight;
    const pct = scrollable > 0 ? Math.min(1, Math.max(0, window.scrollY / scrollable)) : 0;
    bar.style.transform = `scaleX(${pct})`;
  };
  window.addEventListener("scroll", update, { passive: true });
  update();
})();
