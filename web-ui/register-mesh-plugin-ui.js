export async function registerMeshPluginUi(host) {
  host.state.update({ loaded: true, plugin: host.plugin.name });
  return {
    pages: {
      overview({ element, page }) {
        const heading = document.createElement("h2");
        heading.textContent = page.label;
        element.replaceChildren(heading);
        return () => element.replaceChildren();
      },
    },
    configSections: {
      diagnostics({ element }) {
        const note = document.createElement("p");
        note.textContent = "mesh-dev diagnostics active";
        element.replaceChildren(note);
        return () => element.replaceChildren();
      },
    },
  };
}
