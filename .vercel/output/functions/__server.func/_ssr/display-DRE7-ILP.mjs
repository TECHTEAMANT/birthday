import { i as __toESM } from "../_runtime.mjs";
import { a as require_jsx_runtime, n as useQuery, o as require_react } from "../_libs/react+tanstack__react-query.mjs";
import { i as demoContent, n as contentQuery } from "./celebration-DcuChQH8.mjs";
import { t as ThreeBalloons } from "./ThreeBalloons-z5_dGkxt.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/display-DRE7-ILP.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
function DisplayPage() {
	const { data } = useQuery(contentQuery);
	const empty = data && data.media.length === 0 && data.wishes.length === 0;
	const content = data ? empty ? demoContent : data : {
		media: [],
		wishes: []
	};
	const [active, setActive] = (0, import_react.useState)(0);
	const known = (0, import_react.useRef)(/* @__PURE__ */ new Set());
	(0, import_react.useEffect)(() => {
		const media = content.media;
		const newIndex = media.findIndex((m) => !known.current.has(m.id));
		if (newIndex >= 0 && known.current.size > 0) setActive(newIndex);
		else setActive((c) => media.length ? Math.min(c, media.length - 1) : 0);
		known.current = new Set(media.map((m) => m.id));
	}, [content.media]);
	(0, import_react.useEffect)(() => {
		if (content.media.length < 2) return;
		const t = window.setInterval(() => setActive((c) => (c + 1) % content.media.length), 7e3);
		return () => window.clearInterval(t);
	}, [content.media.length]);
	const item = content.media[active];
	const runSeconds = Math.max(28, Math.round(content.wishes.reduce((s, w) => s + w.message.length + w.name.length + 8, 0) * .26));
	const oneLiners = content.wishes.filter((w) => w.message.length <= 90);
	const credit = item ? item.id.startsWith("demo-") ? "Accountsntax.com Team" : prettyName(item.name) : "";
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("main", {
		className: "display-page",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(ThreeBalloons, { restrained: true }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "bunting",
				"aria-hidden": "true",
				children: Array.from({ length: 24 }, (_, i) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {}, i))
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "display-brand",
				children: "Accountsntax.com presents"
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
				className: "display-hero",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "eyebrow",
						children: "Accountsntax.com"
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("h1", { children: [
						"Happy Birthday,",
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("br", {}),
						"Sakshi Garg!"
					] }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "display-subtitle",
						children: "Celebrating vision, leadership, and you."
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("ul", {
						className: "display-traits",
						"aria-label": "Celebrating",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("li", { children: "✨ Visionary" }),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("li", { children: "💖 Kind heart" }),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("li", { children: "🌟 Inspiring leader" }),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("li", { children: "🎯 Driven" })
						]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "display-note",
						children: "Today we celebrate the person who makes every day at Accountsntax.com brighter. Here’s to another year of joy, growth and big wins!"
					})
				]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
				className: "display-media",
				"aria-label": "Birthday slideshow",
				children: [item ? /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "smart-frame",
					children: [
						item.type === "video" ? /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(import_jsx_runtime.Fragment, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("video", {
							className: "smart-blur",
							src: item.src,
							autoPlay: true,
							muted: true,
							loop: true,
							playsInline: true,
							"aria-hidden": "true"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("video", {
							className: "smart-main",
							src: item.src,
							autoPlay: true,
							muted: true,
							loop: true,
							playsInline: true
						})] }) : /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(import_jsx_runtime.Fragment, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("img", {
							className: "smart-blur",
							src: item.src,
							alt: "",
							"aria-hidden": "true"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("img", {
							className: "smart-main kenburns",
							src: item.src,
							alt: `Birthday memory ${active + 1}`
						})] }),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
							className: "display-credit",
							children: ["📷 ", credit]
						}),
						content.media.length > 1 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "display-progress",
							"aria-hidden": "true"
						})
					]
				}, item.id) : /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "media-placeholder",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "placeholder-polaroid",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: "🎈" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", { children: "Memories coming soon" })]
					}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "placeholder-hint",
						children: "Photos and videos shared for Sakshi will appear here"
					})]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
					className: "display-counter",
					children: content.media.length ? `${active + 1} / ${content.media.length}` : "Ready for memories"
				})]
			}),
			content.wishes.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("section", {
				className: "display-wish",
				"aria-label": "Wishes for Sakshi",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
					className: "wish-marquee",
					children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "wish-run",
						style: { animationDuration: `${runSeconds}s` },
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "wish-group",
							children: content.wishes.map((w) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("em", { children: [
								"“",
								w.message,
								"”"
							] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("b", { children: w.name })] }, w.id))
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "wish-group",
							"aria-hidden": "true",
							children: content.wishes.map((w) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("em", { children: [
								"“",
								w.message,
								"”"
							] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("b", { children: w.name })] }, `b-${w.id}`))
						})]
					})
				})
			}),
			oneLiners.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "display-ticker",
				"aria-hidden": "true",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
					className: "ticker-track",
					children: [...oneLiners, ...oneLiners].map((w, i) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
						"💖 ",
						w.message,
						" ",
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("em", { children: ["— ", w.name] })
					] }, i))
				})
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("footer", {
				className: "display-footer",
				children: "With warm wishes from the Accountsntax.com team"
			})
		]
	});
}
function prettyName(name) {
	return name.replace(/\.[a-z0-9]+$/i, "").replace(/[-_]+/g, " ").slice(0, 32) || "Shared memory";
}
//#endregion
export { DisplayPage as component };
