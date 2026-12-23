-- لمة العيلة — schema + RLS
-- كل جدول محمي: القراءة والكتابة للأعضاء المسجلين فقط.
-- المشرف = عمود is_admin في profiles (مش كود في الواجهة).

create extension if not exists pgcrypto;

-- ---------- profiles ----------
create table if not exists public.profiles (
  id uuid primary key references auth.users(id) on delete cascade,
  phone text unique not null,
  name text not null,
  avatar_url text,
  mood text default 'موجود',
  is_admin boolean not null default false,
  reads jsonb not null default '{}'::jsonb,   -- { "all": 1690000000000, "<group uuid>": ... }
  muted jsonb not null default '[]'::jsonb,   -- [group uuid, ...]
  theme text default 'family',
  created_at timestamptz not null default now()
);

-- ---------- groups ----------
create table if not exists public.groups (
  id uuid primary key default gen_random_uuid(),
  name text not null,
  pic_url text,
  admin_id uuid not null references public.profiles(id) on delete cascade,
  created_at timestamptz not null default now()
);

create table if not exists public.group_members (
  group_id uuid not null references public.groups(id) on delete cascade,
  profile_id uuid not null references public.profiles(id) on delete cascade,
  added_at timestamptz not null default now(),
  primary key (group_id, profile_id)
);

-- ---------- messages ----------
create table if not exists public.messages (
  id uuid primary key default gen_random_uuid(),
  group_id uuid references public.groups(id) on delete cascade,  -- null = جروب العيلة العام
  author_id uuid not null references public.profiles(id) on delete cascade,
  body text,
  kind text not null default 'text',          -- text | image | voice | sticker
  media_url text,
  media_w int,
  media_h int,
  reply_to uuid references public.messages(id) on delete set null,
  stars jsonb not null default '[]'::jsonb,   -- [profile uuid, ...]
  deleted boolean not null default false,
  created_at timestamptz not null default now()
);
create index if not exists messages_group_created on public.messages (group_id, created_at desc);

-- ---------- statuses (24h) ----------
create table if not exists public.statuses (
  id uuid primary key default gen_random_uuid(),
  author_id uuid not null references public.profiles(id) on delete cascade,
  body text,
  media_url text,
  created_at timestamptz not null default now(),
  expires_at timestamptz not null default (now() + interval '24 hours')
);

create table if not exists public.status_views (
  status_id uuid not null references public.statuses(id) on delete cascade,
  viewer_id uuid not null references public.profiles(id) on delete cascade,
  seen_at timestamptz not null default now(),
  primary key (status_id, viewer_id)
);

-- ---------- memories / occasions / albums ----------
create table if not exists public.memories (
  id uuid primary key default gen_random_uuid(),
  author_id uuid not null references public.profiles(id) on delete cascade,
  title text not null,
  body text,
  happened_on date,
  media_urls jsonb not null default '[]'::jsonb,
  created_at timestamptz not null default now()
);

create table if not exists public.occasions (
  id uuid primary key default gen_random_uuid(),
  title text not null,
  kind text default 'birthday',
  on_date date not null,
  person_id uuid references public.profiles(id) on delete set null,
  created_by uuid not null references public.profiles(id) on delete cascade,
  created_at timestamptz not null default now()
);

create table if not exists public.album_photos (
  id uuid primary key default gen_random_uuid(),
  occasion_id uuid not null references public.occasions(id) on delete cascade,
  author_id uuid not null references public.profiles(id) on delete cascade,
  media_url text not null,
  caption text,
  created_at timestamptz not null default now()
);

-- ---------- family config (theme only) ----------
create table if not exists public.family_config (
  id int primary key default 1 check (id = 1),
  name text not null default 'لمة العيلة',
  theme text not null default 'light',
  updated_at timestamptz not null default now()
);
insert into public.family_config (id) values (1) on conflict do nothing;

-- ---------- helpers ----------
create or replace function public.is_member() returns boolean
language sql stable security definer set search_path = public as $$
  select exists (select 1 from public.profiles where id = auth.uid());
$$;

create or replace function public.is_admin() returns boolean
language sql stable security definer set search_path = public as $$
  select exists (select 1 from public.profiles where id = auth.uid() and is_admin);
$$;

create or replace function public.in_group(g uuid) returns boolean
language sql stable security definer set search_path = public as $$
  select exists (select 1 from public.group_members where group_id = g and profile_id = auth.uid());
$$;

-- ---------- RLS ----------
alter table public.profiles      enable row level security;
alter table public.groups        enable row level security;
alter table public.group_members enable row level security;
alter table public.messages      enable row level security;
alter table public.statuses      enable row level security;
alter table public.status_views  enable row level security;
alter table public.memories      enable row level security;
alter table public.occasions     enable row level security;
alter table public.album_photos  enable row level security;
alter table public.family_config enable row level security;

-- profiles: أي عضو يقرا كل الأعضاء، ويعدّل صفه هو بس؛ المشرف يقدر يعدّل أي حد (للحذف/التعيين)
drop policy if exists profiles_read on public.profiles;
create policy profiles_read on public.profiles for select using (public.is_member());
drop policy if exists profiles_update_self on public.profiles;
create policy profiles_update_self on public.profiles for update using (id = auth.uid() or public.is_admin());
drop policy if exists profiles_insert_self on public.profiles;
create policy profiles_insert_self on public.profiles for insert with check (id = auth.uid());
drop policy if exists profiles_delete_admin on public.profiles;
create policy profiles_delete_admin on public.profiles for delete using (public.is_admin());

-- groups: الأعضاء يشوفوا الجروبات اللي هما فيها (والمشرف يشوف الكل)، والتعديل لمشرف الجروب أو المشرف العام
drop policy if exists groups_read on public.groups;
create policy groups_read on public.groups for select using (public.is_admin() or admin_id = auth.uid() or public.in_group(id));
drop policy if exists groups_insert on public.groups;
create policy groups_insert on public.groups for insert with check (admin_id = auth.uid() and public.is_member());
drop policy if exists groups_update on public.groups;
create policy groups_update on public.groups for update using (admin_id = auth.uid() or public.is_admin());
drop policy if exists groups_delete on public.groups;
create policy groups_delete on public.groups for delete using (admin_id = auth.uid() or public.is_admin());

-- group_members: القراءة لأعضاء نفس الجروب، والكتابة لمشرف الجروب/العام
drop policy if exists gm_read on public.group_members;
create policy gm_read on public.group_members for select using (profile_id = auth.uid() or public.in_group(group_id) or public.is_admin());
drop policy if exists gm_write on public.group_members;
create policy gm_write on public.group_members for all
  using (public.is_admin() or exists (select 1 from public.groups g where g.id = group_id and g.admin_id = auth.uid()))
  with check (public.is_admin() or exists (select 1 from public.groups g where g.id = group_id and g.admin_id = auth.uid()));

-- messages: قراءة لو عضو في نفس الجروب؛ كتابة باسمك؛ تعديل/حذف لصاحب الرسالة أو المشرف
drop policy if exists messages_read on public.messages;
create policy messages_read on public.messages for select using (
  public.is_member() and (group_id is null or public.in_group(group_id) or public.is_admin())
);
drop policy if exists messages_insert on public.messages;
create policy messages_insert on public.messages for insert with check (
  author_id = auth.uid() and (group_id is null or public.in_group(group_id) or public.is_admin())
);
drop policy if exists messages_update on public.messages;
create policy messages_update on public.messages for update using (author_id = auth.uid() or public.is_admin());
drop policy if exists messages_delete on public.messages;
create policy messages_delete on public.messages for delete using (author_id = auth.uid() or public.is_admin());

-- statuses: كل الأعضاء يشوفوا الحالات اللي لسه في وقتها؛ النشر والمسح لصاحبها
drop policy if exists statuses_read on public.statuses;
create policy statuses_read on public.statuses for select using (public.is_member());
drop policy if exists statuses_write on public.statuses;
create policy statuses_write on public.statuses for insert with check (author_id = auth.uid());
drop policy if exists statuses_del on public.statuses;
create policy statuses_del on public.statuses for delete using (author_id = auth.uid() or public.is_admin());

drop policy if exists sv_read on public.status_views;
create policy sv_read on public.status_views for select using (public.is_member());
drop policy if exists sv_write on public.status_views;
create policy sv_write on public.status_views for insert with check (viewer_id = auth.uid());

-- memories / occasions / albums: كل الأعضاء قراءة، والكتابة للمسجل، والتعديل لصاحب الحاجة أو المشرف
drop policy if exists mem_read on public.memories;
create policy mem_read on public.memories for select using (public.is_member());
drop policy if exists mem_write on public.memories;
create policy mem_write on public.memories for insert with check (author_id = auth.uid());
drop policy if exists mem_mod on public.memories;
create policy mem_mod on public.memories for update using (author_id = auth.uid() or public.is_admin());

drop policy if exists occ_read on public.occasions;
create policy occ_read on public.occasions for select using (public.is_member());
drop policy if exists occ_write on public.occasions;
create policy occ_write on public.occasions for insert with check (created_by = auth.uid());
drop policy if exists occ_mod on public.occasions;
create policy occ_mod on public.occasions for update using (created_by = auth.uid() or public.is_admin());

drop policy if exists alb_read on public.album_photos;
create policy alb_read on public.album_photos for select using (public.is_member());
drop policy if exists alb_write on public.album_photos;
create policy alb_write on public.album_photos for insert with check (author_id = auth.uid());
drop policy if exists alb_del on public.album_photos;
create policy alb_del on public.album_photos for delete using (author_id = auth.uid() or public.is_admin());

-- family_config: الكل يقرا، المشرف بس يغيّر
drop policy if exists cfg_read on public.family_config;
create policy cfg_read on public.family_config for select using (public.is_member());
drop policy if exists cfg_write on public.family_config;
create policy cfg_write on public.family_config for update using (public.is_admin());

-- ---------- storage ----------
insert into storage.buckets (id, name, public) values ('media', 'media', false) on conflict do nothing;

drop policy if exists media_read on storage.objects;
create policy media_read on storage.objects for select using (bucket_id = 'media' and public.is_member());
drop policy if exists media_write on storage.objects;
create policy media_write on storage.objects for insert with check (bucket_id = 'media' and public.is_member());
drop policy if exists media_del on storage.objects;
create policy media_del on storage.objects for delete using (bucket_id = 'media' and public.is_member());

-- ---------- legacy import (نقل بيانات kvdb القديمة بدون كسر كلمات السر) ----------
create table if not exists public.legacy_profiles (
  legacy_id text primary key,
  phone text unique not null,
  name text not null,
  avatar_media text,
  mood text,
  is_admin boolean not null default false,
  reads jsonb not null default '{}'::jsonb,
  muted jsonb not null default '[]'::jsonb,
  claimed_by uuid references public.profiles(id) on delete set null,
  claimed_at timestamptz
);
alter table public.legacy_profiles enable row level security;
-- مفيش سياسة قراءة عامة: الوصول من الدالة security definer بس

alter table public.messages add column if not exists legacy_author text;
alter table public.statuses add column if not exists legacy_author text;
alter table public.memories add column if not exists legacy_author text;

-- أول ما حد يسجّل برقمه، بياخد اسمه وصورته وقراءاته القديمة، ورسايله القديمة تتربط بيه
create or replace function public.claim_legacy(p_phone text) returns json
language plpgsql security definer set search_path = public as $$
declare lp public.legacy_profiles; out_profile public.profiles;
begin
  if auth.uid() is null then raise exception 'not authenticated'; end if;
  select * into lp from public.legacy_profiles where phone = p_phone and claimed_by is null limit 1;
  if lp.legacy_id is null then return json_build_object('claimed', false); end if;

  insert into public.profiles (id, phone, name, mood, is_admin, reads, muted)
  values (auth.uid(), lp.phone, lp.name, coalesce(lp.mood,'موجود'), lp.is_admin, lp.reads, lp.muted)
  on conflict (id) do update set name = coalesce(nullif(public.profiles.name,''), lp.name), is_admin = lp.is_admin;

  update public.messages set author_id = auth.uid() where legacy_author = lp.legacy_id and author_id is null;
  update public.statuses set author_id = auth.uid() where legacy_author = lp.legacy_id and author_id is null;
  update public.memories set author_id = auth.uid() where legacy_author = lp.legacy_id and author_id is null;
  update public.legacy_profiles set claimed_by = auth.uid(), claimed_at = now() where legacy_id = lp.legacy_id;

  select * into out_profile from public.profiles where id = auth.uid();
  return json_build_object('claimed', true, 'name', lp.name, 'avatar_media', lp.avatar_media, 'is_admin', lp.is_admin);
end $$;

grant execute on function public.claim_legacy(text) to authenticated;
