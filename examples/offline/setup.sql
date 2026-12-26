create extension if not exists kyber;
create extension if not exists vector;

create table tasks (
  id uuid primary key default gen_random_uuid(),
  owner text not null default current_setting('app.user_id', true),
  title text not null check (title <> ''),
  done bool not null default false,
  shared bool not null default true,
  embedding vector(64) not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create index on tasks using hnsw (embedding vector_l2_ops);

-- An ordinary trigger, which runs in the browser too, since server.ts names its function: a task edited with no network has its new time at once.
create function touch() returns trigger language plpgsql as $$
begin
  new.updated_at = now();
  return new;
end $$;
create trigger touch before update on tasks for each row execute function touch();

do $$ begin create role offline_example_user; exception when duplicate_object then null; end $$;
grant offline_example_user to current_user;
grant select, insert, update, delete on tasks to offline_example_user;

-- Shared tasks are everyone's to read and change, and only their owner's to delete.
alter table tasks enable row level security;
create policy reads on tasks for select to offline_example_user using (shared or owner = current_setting('app.user_id', true));
create policy adds on tasks for insert to offline_example_user with check (owner = current_setting('app.user_id', true));
create policy changes on tasks for update to offline_example_user using (shared or owner = current_setting('app.user_id', true));
create policy deletes on tasks for delete to offline_example_user using (owner = current_setting('app.user_id', true));
