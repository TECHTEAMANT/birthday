import { createFileRoute } from "@tanstack/react-router";
import { useQuery } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { contentQuery, demoContent } from "@/lib/celebration";
import ThreeBalloons from "@/components/ThreeBalloons";
import brandLogo from "../../Logo/logo776x120.png";

const SLIDE_ANIMS = [
  "slide-anim-dissolve",
  "slide-anim-flip",
  "slide-anim-glide",
  "slide-anim-drop",
] as const;

export const Route = createFileRoute("/display")({
  head: () => ({
    meta: [
      { title: "Happy Birthday, Sakshi Garg! | Accountsntax.com" },
      { name: "description", content: "Projector display for Sakshi Garg's birthday celebration." },
      { property: "og:title", content: "Happy Birthday, Sakshi Garg! | Accountsntax.com" },
      { property: "og:description", content: "Projector display for Sakshi Garg's birthday celebration." },
      { property: "og:type", content: "website" },
      { name: "twitter:card", content: "summary_large_image" },
    ],
  }),
  component: DisplayPage,
});

function DisplayPage() {
  const { data } = useQuery(contentQuery);
  const empty = data && data.media.length === 0 && data.wishes.length === 0;
  const content = data ? (empty ? demoContent : data) : { media: [], wishes: [] };
  const [active, setActive] = useState(0);
  const [animIdx, setAnimIdx] = useState(0);
  const [brokenIds, setBrokenIds] = useState<Set<string>>(() => new Set());
  const [soundBlocked, setSoundBlocked] = useState(false);
  const videoRef = useRef<HTMLVideoElement | null>(null);
  const keepAwakeVideoRef = useRef<HTMLVideoElement | null>(null);
  const known = useRef<Set<string>>(new Set());
  const visibleMedia = content.media.filter((m) => !brokenIds.has(m.id));
  const markBroken = (id: string) =>
    setBrokenIds((prev) => {
      if (prev.has(id)) return prev;
      const next = new Set(prev);
      next.add(id);
      return next;
    });

  const advanceSlide = () => {
    if (visibleMedia.length < 2) return;
    setActive((c) => (c + 1) % visibleMedia.length);
    setAnimIdx((prev) => {
      const next = Math.floor(Math.random() * (SLIDE_ANIMS.length - 1));
      return next >= prev ? next + 1 : next;
    });
  };

  useEffect(() => {
    const newIndex = visibleMedia.findIndex((m) => !known.current.has(m.id));
    if (newIndex >= 0 && known.current.size > 0) setActive(newIndex);
    else setActive((c) => (visibleMedia.length ? Math.min(c, visibleMedia.length - 1) : 0));
    known.current = new Set(visibleMedia.map((m) => m.id));
  }, [visibleMedia.length, content.media]);

  const item = visibleMedia[active];

  useEffect(() => {
    if (visibleMedia.length < 2 || item?.type === "video") return;
    const t = window.setTimeout(advanceSlide, 3000);
    return () => window.clearTimeout(t);
  }, [active, visibleMedia.length, item?.id, item?.type]);

  useEffect(() => {
    if (item?.type !== "video") {
      setSoundBlocked(false);
      return;
    }
    const el = videoRef.current;
    if (!el) return;
    let cancelled = false;
    el.muted = false;
    el.play().then(
      () => {
        if (!cancelled) setSoundBlocked(false);
      },
      () => {
        if (cancelled) return;
        el.muted = true;
        setSoundBlocked(true);
        void el.play().catch(() => {});
      },
    );
    return () => {
      cancelled = true;
    };
  }, [item?.id, item?.type]);

  useEffect(() => {
    for (const m of visibleMedia) {
      if (m.type === "image" && m.src) {
        const img = new Image();
        img.src = m.src;
      }
    }
  }, [content.media]);

  useEffect(() => {
    let sentinel: { release: () => Promise<void> } | null = null;
    let disposed = false;

    const requestWakeLock = async () => {
      try {
        const wl = (navigator as Navigator & { wakeLock?: { request: (t: "screen") => Promise<{ release: () => Promise<void> }> } }).wakeLock;
        if (!wl || disposed) return;
        sentinel = await wl.request("screen");
      } catch {
        // Ignore if Wake Lock is unsupported or blocked.
      }
    };

    const onVisibility = () => {
      if (document.visibilityState === "visible") {
        void requestWakeLock();
        void keepAwakeVideoRef.current?.play().catch(() => {});
      }
    };

    void requestWakeLock();
    document.addEventListener("visibilitychange", onVisibility);

    // Silent 1fps 2x2 video stream fallback so Fire TV / Amazon Silk keeps the screen awake
    let stream: MediaStream | undefined;
    try {
      const canvas = document.createElement("canvas");
      canvas.width = 2;
      canvas.height = 2;
      const ctx = canvas.getContext("2d");
      ctx?.fillRect(0, 0, 2, 2);
      const capture = (canvas as HTMLCanvasElement & { captureStream?: (fps?: number) => MediaStream }).captureStream;
      if (typeof capture === "function" && keepAwakeVideoRef.current) {
        stream = capture.call(canvas, 1);
        keepAwakeVideoRef.current.srcObject = stream;
        void keepAwakeVideoRef.current.play().catch(() => {});
      }
    } catch {
      // Ignore if captureStream is unavailable.
    }

    return () => {
      disposed = true;
      document.removeEventListener("visibilitychange", onVisibility);
      void sentinel?.release().catch(() => {});
      stream?.getTracks().forEach((t) => t.stop());
    };
  }, []);
  const runSeconds = Math.max(
    14,
    Math.round(content.wishes.reduce((s, w) => s + w.message.length + w.name.length + 8, 0) * 0.14),
  );
  return <main className="display-page"><video ref={keepAwakeVideoRef} muted autoPlay playsInline aria-hidden="true" style={{ position: "fixed", width: 1, height: 1, opacity: 0.001, pointerEvents: "none" }} /><ThreeBalloons restrained /><div className="bunting" aria-hidden="true">{Array.from({ length: 24 }, (_, i) => <span key={i} />)}</div><div className="display-brand"><img className="display-logo" src={brandLogo} alt="Accountsntax.com" /></div><section className="display-hero"><h1>Happy Birthday,<br />Sakshi Garg!</h1><p className="display-subtitle">Celebrating vision, leadership, and you.</p><ul className="display-traits" aria-label="Celebrating"><li>✨ Visionary</li><li>💖 Kind heart</li><li>🌟 Inspiring leader</li><li>🎯 Goal-driven</li></ul><p className="display-note">Today we celebrate the person who makes every day at Accountsntax brighter. Here’s to another year of joy, growth and big wins!</p></section><section className="display-media" aria-label="Birthday slideshow">{item ? <div className={`smart-frame ${SLIDE_ANIMS[animIdx]}`} key={item.id}>{item.type === "video" ? <><video className="smart-blur" src={item.src} autoPlay muted loop playsInline aria-hidden="true" /><video ref={videoRef} className="smart-main" src={item.src} autoPlay loop={visibleMedia.length === 1} playsInline onEnded={advanceSlide} onError={() => markBroken(item.id)} />{soundBlocked && <button type="button" onClick={() => { if (videoRef.current) { videoRef.current.muted = false; void videoRef.current.play(); setSoundBlocked(false); } }} style={{ position: "absolute", right: "1rem", bottom: "1rem", zIndex: 5, padding: ".45rem .85rem", borderRadius: "999px", border: "1px solid rgba(246,198,197,.55)", background: "rgba(16,11,18,.82)", color: "#fff4ef", fontSize: ".8rem", cursor: "pointer" }}>🔊 Tap for sound</button>}</> : <><img className="smart-blur" src={item.src} alt="" aria-hidden="true" /><img className="smart-main kenburns" src={item.src} alt={`Birthday memory ${active + 1}`} onError={() => markBroken(item.id)} /></>}</div> : <div className="media-placeholder"><div className="placeholder-polaroid"><span>🎈</span><p>Memories coming soon</p></div><p className="placeholder-hint">Photos and videos shared for Sakshi will appear here</p></div>}</section>{content.wishes.length > 0 && <section className="display-wish" aria-label="Wishes for Sakshi"><div className="wish-marquee"><div className="wish-run" style={content.wishes.length === 1 ? { animation: "none", margin: "0 auto" } : { animationDuration: `${runSeconds}s` }}><div className="wish-group" style={content.wishes.length === 1 ? { paddingRight: 0 } : undefined}>{content.wishes.map((w) => <span key={w.id}><em>“{w.message}”</em><b>- {w.name}</b></span>)}</div>{content.wishes.length > 1 && <div className="wish-group" aria-hidden="true">{content.wishes.map((w) => <span key={`b-${w.id}`}><em>“{w.message}”</em><b>- {w.name}</b></span>)}</div>}</div></div></section>}<footer className="display-footer">With warm wishes from the Accountsntax.com team</footer></main>;
}
