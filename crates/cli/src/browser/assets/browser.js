(() => {
  "use strict";

  const root = document.documentElement;
  const themeButton = document.getElementById("theme");
  const themes = ["system", "light", "dark"];
  let theme = "system";
  try {
    theme = localStorage.getItem("threadline-theme") || "system";
  } catch (_) {}
  if (!themes.includes(theme)) theme = "system";

  function applyTheme() {
    if (theme === "system") delete root.dataset.theme;
    else root.dataset.theme = theme;
    if (themeButton) themeButton.textContent = `Theme: ${theme}`;
  }
  applyTheme();

  if (themeButton) {
    themeButton.addEventListener("click", () => {
      theme = themes[(themes.indexOf(theme) + 1) % themes.length];
      try { localStorage.setItem("threadline-theme", theme); } catch (_) {}
      applyTheme();
    });
  }

  const toast = document.getElementById("toast");
  function announce(message) {
    if (!toast) return;
    toast.textContent = message;
    window.setTimeout(() => { toast.textContent = ""; }, 2200);
  }

  document.querySelectorAll("button[data-copy]").forEach((button) => {
    button.addEventListener("click", async () => {
      const value = button.dataset.copy || "";
      try {
        await navigator.clipboard.writeText(value);
        announce("Copied to clipboard.");
      } catch (_) {
        const container = button.closest(".identity");
        const code = container && container.querySelector("code");
        if (code) {
          const range = document.createRange();
          range.selectNodeContents(code);
          const selection = window.getSelection();
          selection.removeAllRanges();
          selection.addRange(range);
          announce("Text selected; press your copy shortcut.");
        }
      }
    });
  });

  document.addEventListener("toggle", async (event) => {
    const details = event.target.closest("details.full-content");
    if (!details) return;
    const previews = details.parentElement.querySelectorAll(":scope > .step-preview");
    const showPreview = () => previews.forEach((preview) => { preview.hidden = false; });
    const hidePreview = () => previews.forEach((preview) => { preview.hidden = true; });
    if (!details.open) {
      showPreview();
      return;
    }
    hidePreview();
    if (details.dataset.loaded) return;
    const target = details.querySelector("[data-full-target]");
    if (!target) return;
    target.querySelector(".load-error")?.remove();
    details.dataset.loaded = "loading";
    details.setAttribute("aria-busy", "true");
    try {
      const response = await fetch(details.dataset.fullUrl, {
        headers: { "X-Requested-With": "fetch" }
      });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      target.innerHTML = await response.text();
      details.dataset.loaded = "true";
    } catch (_) {
      const message = "The full content could not be loaded. Close and open it to try again.";
      const error = document.createElement("p");
      error.className = "load-error";
      error.textContent = message;
      target.prepend(error);
      announce(message);
      delete details.dataset.loaded;
      showPreview();
    } finally {
      details.removeAttribute("aria-busy");
    }
  }, true);
})();
