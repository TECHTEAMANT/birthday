import { i as __toESM } from "../_runtime.mjs";
import { a as require_jsx_runtime, o as require_react } from "../_libs/react+tanstack__react-query.mjs";
import { t as ThreeBalloons } from "./ThreeBalloons-z5_dGkxt.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/routes-CaHvjGAF.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
var scenes = [[
	"Accountsntax.com",
	"Celebrating the founder",
	"A celebration of vision, leadership, and the people brought together by it."
], [
	"Today",
	"A special celebration",
	"From everyone at Accountsntax.com, with warm birthday wishes."
]];
function HomePage() {
	const [slides, setSlides] = (0, import_react.useState)([]);
	const [activeSlide, setActiveSlide] = (0, import_react.useState)(0);
	const [paused, setPaused] = (0, import_react.useState)(false);
	const [wishes, setWishes] = (0, import_react.useState)([]);
	const [wishName, setWishName] = (0, import_react.useState)("");
	const [wishMessage, setWishMessage] = (0, import_react.useState)("");
	(0, import_react.useEffect)(() => {
		const observer = new IntersectionObserver((entries) => {
			entries.forEach((entry) => entry.target.classList.toggle("is-visible", entry.isIntersecting));
		}, { threshold: .35 });
		document.querySelectorAll(".reveal").forEach((element) => observer.observe(element));
		return () => observer.disconnect();
	}, []);
	(0, import_react.useEffect)(() => {
		if (paused || slides.length < 2) return;
		const timer = window.setInterval(() => setActiveSlide((current) => (current + 1) % slides.length), 4500);
		return () => window.clearInterval(timer);
	}, [paused, slides.length]);
	function addImages(event) {
		const added = Array.from(event.target.files ?? []).filter((file) => file.type.startsWith("image/")).map((file) => ({
			url: URL.createObjectURL(file),
			name: file.name
		}));
		setSlides((current) => [...current, ...added]);
		setActiveSlide(0);
	}
	function addWish(event) {
		event.preventDefault();
		if (!wishName.trim() || !wishMessage.trim()) return;
		setWishes((current) => [...current, {
			name: wishName.trim(),
			message: wishMessage.trim()
		}]);
		setWishName("");
		setWishMessage("");
	}
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "birthday-home",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(ThreeBalloons, {}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "bunting",
				"aria-hidden": "true",
				children: Array.from({ length: 24 }, (_, i) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {}, i))
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("a", {
				className: "skip",
				href: "#invitation",
				children: "Skip to the page"
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("header", {
				className: "invitation",
				id: "invitation",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
						className: "invitation-sky",
						"aria-hidden": "true"
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "eyebrow",
						children: "Accountsntax.com presents"
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h1", { children: "Sakshi Garg" }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "invitation-line",
						children: "Founder, Accountsntax.com"
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "invitation-note",
						children: "A birthday celebration on the big screen"
					})
				]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("main", { children: [
				scenes.map(([label, title, ...lines], sceneIndex) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("section", {
					className: `memory memory-${sceneIndex} reveal`,
					children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "memory-stage",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "scene-glow",
							"aria-hidden": "true"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "scene-copy",
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
									className: "eyebrow",
									children: label
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h2", { children: title }),
								lines.map((line) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
									className: "scene-line",
									children: line
								}, line))
							]
						})]
					})
				}, label)),
				/* @__PURE__ */ (0, import_jsx_runtime.jsx)("section", {
					className: "memory gallery reveal",
					"aria-labelledby": "gallery-title",
					children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "memory-stage gallery-stage",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: "scene-copy gallery-copy",
								children: [
									/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
										className: "eyebrow",
										children: "Memories"
									}),
									/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h2", {
										id: "gallery-title",
										children: "A little slideshow for you"
									}),
									/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
										className: "scene-line is-visible",
										children: "Upload the images you want to appear here. The live site will store them permanently once Vercel storage is connected."
									})
								]
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: "slideshow",
								onMouseEnter: () => setPaused(true),
								onMouseLeave: () => setPaused(false),
								onFocus: () => setPaused(true),
								onBlur: () => setPaused(false),
								children: [slides[activeSlide] ? /* @__PURE__ */ (0, import_jsx_runtime.jsx)("img", {
									src: slides[activeSlide].url,
									alt: `Uploaded memory ${activeSlide + 1}`
								}) : /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
									className: "slideshow-empty",
									children: "Your uploaded images will appear here, one at a time."
								}), slides.length > 1 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
									className: "slide-controls",
									children: [
										/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
											type: "button",
											onClick: () => setActiveSlide((activeSlide - 1 + slides.length) % slides.length),
											"aria-label": "Previous image",
											children: "←"
										}),
										/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
											activeSlide + 1,
											" / ",
											slides.length
										] }),
										/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
											type: "button",
											onClick: () => setActiveSlide((activeSlide + 1) % slides.length),
											"aria-label": "Next image",
											children: "→"
										})
									]
								})]
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("label", {
								className: "upload-button",
								children: ["Choose images", /* @__PURE__ */ (0, import_jsx_runtime.jsx)("input", {
									type: "file",
									accept: "image/*",
									multiple: true,
									onChange: addImages
								})]
							})
						]
					})
				}),
				/* @__PURE__ */ (0, import_jsx_runtime.jsx)("section", {
					className: "memory wishes reveal",
					"aria-labelledby": "wishes-title",
					children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "memory-stage wishes-stage",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: "scene-copy wishes-copy",
								children: [
									/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
										className: "eyebrow",
										children: "Wishes"
									}),
									/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h2", {
										id: "wishes-title",
										children: "Leave a birthday message"
									}),
									/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
										className: "scene-line is-visible",
										children: "Add your own name and wish. It will appear below while you build the page."
									})
								]
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("form", {
								className: "wish-form",
								onSubmit: addWish,
								children: [
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("label", { children: ["Name", /* @__PURE__ */ (0, import_jsx_runtime.jsx)("input", {
										value: wishName,
										onChange: (event) => setWishName(event.target.value),
										required: true
									})] }),
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("label", { children: ["Your wish", /* @__PURE__ */ (0, import_jsx_runtime.jsx)("textarea", {
										value: wishMessage,
										onChange: (event) => setWishMessage(event.target.value),
										rows: 4,
										required: true
									})] }),
									/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
										type: "submit",
										children: "Add wish"
									})
								]
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
								className: "wish-list",
								children: wishes.length === 0 ? /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
									className: "wish-empty",
									children: "Your messages will appear here."
								}) : wishes.map((wish, index) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("article", {
									className: "wish-card",
									children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", { children: wish.message }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("small", { children: ["— ", wish.name] })]
								}, `${wish.name}-${index}`))
							})
						]
					})
				}),
				/* @__PURE__ */ (0, import_jsx_runtime.jsx)("section", {
					className: "memory chalk reveal",
					children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "memory-stage",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "chalk-wall",
							"aria-hidden": "true",
							children: "Assets = Capital + Liabilities"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "scene-copy",
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
									className: "eyebrow",
									children: "The team"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h2", { children: "One celebration, many wishes" }),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
									className: "chalk-copy",
									children: "Add the messages from everyone who wants to wish Sakshi."
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
									className: "scene-line is-visible",
									children: "Every message becomes part of the presentation."
								})
							]
						})]
					})
				}),
				/* @__PURE__ */ (0, import_jsx_runtime.jsx)("section", {
					className: "memory aether reveal",
					children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "memory-stage",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "aether-wash",
							"aria-hidden": "true"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "manuscript",
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
									className: "eyebrow",
									children: "With appreciation"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h2", { children: "Happy Birthday, Sakshi!" }),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", { children: "Thank you for building Accountsntax.com with vision and purpose." }),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", { children: "Today is for celebrating you." }),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
									className: "gold-line",
									children: "From the Accountsntax.com team"
								})
							]
						})]
					})
				})
			] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("footer", {
				className: "dedication",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "dedication-line",
						children: "Happy Birthday, Sakshi!"
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", { children: "A celebration from Accountsntax.com." }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "colophon",
						children: "Written once. Kept quietly."
					})
				]
			})
		]
	});
}
//#endregion
export { HomePage as component };
