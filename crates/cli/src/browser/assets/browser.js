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
})();
