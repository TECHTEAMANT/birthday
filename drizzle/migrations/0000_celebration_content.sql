CREATE TABLE public.wishes (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), name text NOT NULL, message text NOT NULL, created_at timestamptz NOT NULL DEFAULT now());
GRANT SELECT, INSERT, DELETE ON public.wishes TO anon, authenticated;
GRANT ALL ON public.wishes TO service_role;
ALTER TABLE public.wishes ENABLE ROW LEVEL SECURITY;
CREATE POLICY "wishes read" ON public.wishes FOR SELECT TO anon, authenticated USING (true);
CREATE POLICY "wishes insert" ON public.wishes FOR INSERT TO anon, authenticated WITH CHECK (length(name) BETWEEN 1 AND 120 AND length(message) BETWEEN 1 AND 2000);
CREATE POLICY "wishes delete" ON public.wishes FOR DELETE TO anon, authenticated USING (true);

CREATE TABLE public.media (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), type text NOT NULL CHECK (type IN ('image','video')), path text NOT NULL, name text NOT NULL, created_at timestamptz NOT NULL DEFAULT now());
GRANT SELECT, INSERT, DELETE ON public.media TO anon, authenticated;
GRANT ALL ON public.media TO service_role;
ALTER TABLE public.media ENABLE ROW LEVEL SECURITY;
CREATE POLICY "media read" ON public.media FOR SELECT TO anon, authenticated USING (true);
CREATE POLICY "media insert" ON public.media FOR INSERT TO anon, authenticated WITH CHECK (length(name) BETWEEN 1 AND 300);
CREATE POLICY "media delete" ON public.media FOR DELETE TO anon, authenticated USING (true);

CREATE POLICY "celebration media upload" ON storage.objects FOR INSERT TO anon, authenticated WITH CHECK (bucket_id = 'celebration-media');
CREATE POLICY "celebration media remove" ON storage.objects FOR DELETE TO anon, authenticated USING (bucket_id = 'celebration-media');