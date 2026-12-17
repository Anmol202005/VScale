# Dashboard design

VScale's console uses a neutral dark palette, a compact information hierarchy, and a small set of repeated components. The interface is organized around database operations: topology, traffic, shard placement, and SQL execution.

## References

- [PlanetScale's database overview](https://planetscale.com/blog/our-new-database-overview-page): the primary visual reference for a topology-led database console. Its infrastructure diagram and adjacent metrics informed the overview's side-by-side layout.
- [Vercel Geist colors](https://vercel.com/geist/colors) and [typography](https://vercel.com/geist/typography): references for neutral surface hierarchy, readable secondary labels, consistent border strength, and tabular numbers.
- [Grafana dashboard best practices](https://grafana.com/docs/grafana/latest/visualizations/dashboards/build-dashboards/best-practices/): guidance for focused charts, explicit units, meaningful color, and navigation from overview to detail.

These references informed an original implementation. No third-party screenshots, logos, templates, or application code are bundled in the dashboard.

## Visual rules

| Element | Treatment |
| --- | --- |
| Page and navigation | Graphite surfaces, quiet dividers, a persistent project header |
| Accent | Restrained amber for the current section and primary action |
| Status | Text with green, amber, or red indicators; color is never the only signal |
| Metrics | A continuous strip with tabular monospace values and shared separators |
| Topology | A contained node canvas with real addresses, ranges, and registration state |
| Charts | Blue request line, muted orange errors, visible units, and actual sample times |
| Tables | Compact rows, aligned values, subdued headers, horizontal scrolling when needed |
| Icons | Consistent inline SVG line icons; no platform-dependent decorative glyphs |
| SQL | A dark editor, visible focus, and an amber execution action |

The system uses local assets and system fonts. There are no remote font requests or new frontend dependencies. Mobile navigation scrolls horizontally and data tables retain their own scroll area.

## Brief for future changes

Design a practical PostgreSQL operations console. Use a neutral graphite palette, restrained amber interaction accents, readable labels, tabular numbers, and consistent line icons. Give topology and request traffic priority. Prefer shared borders and continuous groups over repeated floating cards. Reserve color for actions, status, and chart series. Use literal operational copy and show real data only. Preserve the existing seven views, keyboard interactions, exports, filtering, and query behavior. Keep the layout usable on a narrow mobile screen. Avoid promotional headings, decorative gradients, oversized numbers, invented trends, and controls that have no function.

## Verification

The redesigned console was inspected in a browser at its default desktop viewport and at 390px mobile width. All seven views, filtering, pause/resume, SQL success and validation errors, CSV export, and JSON snapshot export were checked. Neither viewport had page-level horizontal overflow. The repository screenshots show the running local two-shard cluster.
