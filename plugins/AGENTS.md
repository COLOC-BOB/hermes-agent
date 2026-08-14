# Plugin Instructions

Scope: plugin framework and bundled plugins. Kanban adds its scoped rules.

Repository-wide rules in the root `AGENTS.md` apply before this file.

## Boundary rules

- Plugins never patch or special-case core. Widen a generic hook/ABC/context
  surface for a concrete need, then implement entirely behind it.
- New third-party products, vendor services, observability backends, and memory
  providers ship as standalone user/pip plugins rather than new in-tree plugin
  directories. Existing bundled plugins may receive maintenance and fixes.
- Hooks need a concrete consumer and defined ownership, order, and errors.
- Plugin configuration is namespaced under `plugins` or the owning subsystem;
  credentials use established secret setup. Plugins must not invent public
  `HERMES_*` behavior settings.

## Discovery surfaces

- General plugins use `PluginManager` and `register(ctx)`. Importing
  `model_tools.py` may trigger discovery; earlier readers call the idempotent
  discovery entry point.
- Memory providers implement `agent.memory_provider.MemoryProvider` and are
  orchestrated by `agent.memory_manager`. Keep setup/lifecycle behavior behind
  the ABC. Provider-specific CLI commands are exposed only for the currently
  active memory provider so disabled providers do not clutter the CLI.
- Model-provider plugins use the separate lazy discovery in `providers/` and
  register `ProviderProfile` objects. Do not import them through the general
  manager and double-register profiles. User providers override bundled names.
- Other provider families stay behind their owning ABC/orchestrator.

## Compatibility and testing

Treat plugin load failures as isolated unless the plugin is explicitly required.
Keep entry-point, user-directory, and bundled discovery deterministic. Validate
disabled/unconfigured behavior so a plugin has zero prompt/tool footprint when
inactive.

Test the plugin, framework discovery/setup, and relevant agent/tool integration.
Exercise a temporary plugin/entry-point fixture, not only import mocks.

References: `website/docs/developer-guide/plugins/`.
