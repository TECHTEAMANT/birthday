import { createFileRoute } from "@tanstack/react-router";
import ThreeBalloons from "@/components/ThreeBalloons";
import { type ChangeEvent, type FormEvent, useEffect, useState } from "react";


export const Route = createFileRoute("/")({
  head: () => ({
    meta: [
      { title: "Happy Birthday, Sakshi Garg | Accountsntax.com" },
      { name: "description", content: "A birthday celebration for Sakshi Garg, founder of Accountsntax.com." },
      { property: "og:title", content: "Happy Birthday, Sakshi Garg | Accountsntax.com" },
      { property: "og:description", content: "A birthday celebration for Sakshi Garg, founder of Accountsntax.com." },
      { property: "og:type", content: "website" },
      { name: "twitter:card", content: "summary_large_image" },
    ],
  }),
  component: HomePage,
});
type Wish = { name: string; message: string };
type Slide = { url: string; name: string };

const scenes = [
  ["Accountsntax.com", "Celebrating the founder", "A celebration of vision, leadership, and the people brought together by it."],
  ["Today", "A special celebration", "From everyone at Accountsntax.com, with warm birthday wishes."]
] as const;

function HomePage() {
  const [slides, setSlides] = useState<Slide[]>([]);
  const [activeSlide, setActiveSlide] = useState(0);
  const [paused, setPaused] = useState(false);
  const [wishes, setWishes] = useState<Wish[]>([]);
  const [wishName, setWishName] = useState("");
  const [wishMessage, setWishMessage] = useState("");

  useEffect(() => {
    const observer = new IntersectionObserver((entries) => {
      entries.forEach((entry) => entry.target.classList.toggle("is-visible", entry.isIntersecting));
    }, { threshold: 0.35 });
    document.querySelectorAll(".reveal").forEach((element) => observer.observe(element));
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    if (paused || slides.length < 2) return;
    const timer = window.setInterval(() => setActiveSlide((current) => (current + 1) % slides.length), 4500);
    return () => window.clearInterval(timer);
  }, [paused, slides.length]);

  function addImages(event: ChangeEvent<HTMLInputElement>) {
    const files = Array.from(event.target.files ?? []).filter((file) => file.type.startsWith("image/"));
    const added = files.map((file) => ({ url: URL.createObjectURL(file), name: file.name }));
    setSlides((current) => [...current, ...added]);
    setActiveSlide(0);
  }

  function addWish(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!wishName.trim() || !wishMessage.trim()) return;
    setWishes((current) => [...current, { name: wishName.trim(), message: wishMessage.trim() }]);
    setWishName("");
    setWishMessage("");
  }

  return (
    <div className="birthday-home"><ThreeBalloons /><div className="bunting" aria-hidden="true">{Array.from({ length: 24 }, (_, i) => <span key={i} />)}</div>
      <a className="skip" href="#invitation">Skip to the page</a>
      <header className="invitation" id="invitation">
        <div className="invitation-sky" aria-hidden="true" />
        <p className="eyebrow">Accountsntax.com presents</p>
        <h1>Sakshi Garg</h1>
        <p className="invitation-line">Founder, Accountsntax.com</p>
        <p className="invitation-note">A birthday celebration on the big screen</p>
      </header>

      <main>
        {scenes.map(([label, title, ...lines], sceneIndex) => (
          <section className={`memory memory-${sceneIndex} reveal`} key={label}>
            <div className="memory-stage">
              <div className="scene-glow" aria-hidden="true" />
              <div className="scene-copy">
                <p className="eyebrow">{label}</p>
                <h2>{title}</h2>
                {lines.map((line) => <p className="scene-line" key={line}>{line}</p>)}
              </div>
            </div>
          </section>
        ))}

        <section className="memory gallery reveal" aria-labelledby="gallery-title">
          <div className="memory-stage gallery-stage">
            <div className="scene-copy gallery-copy">
              <p className="eyebrow">Memories</p>
              <h2 id="gallery-title">A little slideshow for you</h2>
              <p className="scene-line is-visible">Upload the images you want to appear here. The live site will store them permanently once Vercel storage is connected.</p>
            </div>
            <div className="slideshow" onMouseEnter={() => setPaused(true)} onMouseLeave={() => setPaused(false)} onFocus={() => setPaused(true)} onBlur={() => setPaused(false)}>
              {slides[activeSlide] ? <img src={slides[activeSlide]!.url} alt={`Uploaded memory ${activeSlide + 1}`} /> : <div className="slideshow-empty">Your uploaded images will appear here, one at a time.</div>}
              {slides.length > 1 && <div className="slide-controls"><button type="button" onClick={() => setActiveSlide((activeSlide - 1 + slides.length) % slides.length)} aria-label="Previous image">←</button><span>{activeSlide + 1} / {slides.length}</span><button type="button" onClick={() => setActiveSlide((activeSlide + 1) % slides.length)} aria-label="Next image">→</button></div>}
            </div>
            <label className="upload-button">Choose images<input type="file" accept="image/*" multiple onChange={addImages} /></label>
          </div>
        </section>

        <section className="memory wishes reveal" aria-labelledby="wishes-title">
          <div className="memory-stage wishes-stage">
            <div className="scene-copy wishes-copy"><p className="eyebrow">Wishes</p><h2 id="wishes-title">Leave a birthday message</h2><p className="scene-line is-visible">Add your own name and wish. It will appear below while you build the page.</p></div>
            <form className="wish-form" onSubmit={addWish}><label>Name<input value={wishName} onChange={(event) => setWishName(event.target.value)} required /></label><label>Your wish<textarea value={wishMessage} onChange={(event) => setWishMessage(event.target.value)} rows={4} required /></label><button type="submit">Add wish</button></form>
            <div className="wish-list">{wishes.length === 0 ? <p className="wish-empty">Your messages will appear here.</p> : wishes.map((wish, index) => <article className="wish-card" key={`${wish.name}-${index}`}><p>{wish.message}</p><small>— {wish.name}</small></article>)}</div>
          </div>
        </section>

        <section className="memory chalk reveal">
          <div className="memory-stage">
            <div className="chalk-wall" aria-hidden="true">Assets = Capital + Liabilities</div>
            <div className="scene-copy">
              <p className="eyebrow">The team</p>
              <h2>One celebration, many wishes</h2>
              <p className="chalk-copy">Add the messages from everyone who wants to wish Sakshi.</p>
              <p className="scene-line is-visible">Every message becomes part of the presentation.</p>
            </div>
          </div>
        </section>

        <section className="memory aether reveal">
          <div className="memory-stage">
            <div className="aether-wash" aria-hidden="true" />
            <div className="manuscript">
              <p className="eyebrow">With appreciation</p>
              <h2>Happy Birthday, Sakshi!</h2>
              <p>Thank you for building Accountsntax.com with vision and purpose.</p>
              <p>Today is for celebrating you.</p>
              <p className="gold-line">From the Accountsntax.com team</p>
            </div>
          </div>
        </section>
      </main>

      <footer className="dedication">
        <p className="dedication-line">Happy Birthday, Sakshi!</p>
        <p>A celebration from Accountsntax.com.</p>
        <p className="colophon">Written once. Kept quietly.</p>
      </footer>
    </div>
  );
}
