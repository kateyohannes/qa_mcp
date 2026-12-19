CREATE SCHEMA IF NOT EXISTS identity;
CREATE SCHEMA IF NOT EXISTS organization;
CREATE SCHEMA IF NOT EXISTS people;
CREATE SCHEMA IF NOT EXISTS academics;
CREATE SCHEMA IF NOT EXISTS assessment;
CREATE SCHEMA IF NOT EXISTS billing;
CREATE SCHEMA IF NOT EXISTS messaging;
CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS jobs;

CREATE TABLE IF NOT EXISTS identity.users (
  id uuid PRIMARY KEY,
  login text NOT NULL UNIQUE,
  name text NOT NULL,
  password_hash text NOT NULL,
  status text NOT NULL DEFAULT 'active',
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS identity.sessions (
  id uuid PRIMARY KEY,
  user_id uuid NOT NULL REFERENCES identity.users (id),
  token_hash text NOT NULL UNIQUE,
  expires_at timestamptz NOT NULL,
  revoked_at timestamptz
);

CREATE TABLE IF NOT EXISTS identity.roles (
  id uuid PRIMARY KEY,
  name text NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS identity.role_assignments (
  id uuid PRIMARY KEY,
  user_id uuid NOT NULL REFERENCES identity.users (id),
  role_id uuid NOT NULL REFERENCES identity.roles (id),
  UNIQUE (user_id, role_id)
);

CREATE TABLE IF NOT EXISTS organization.schools (
  id uuid PRIMARY KEY,
  name text NOT NULL,
  phone text,
  city text
);

CREATE TABLE IF NOT EXISTS organization.branches (
  id uuid PRIMARY KEY,
  school_id uuid NOT NULL REFERENCES organization.schools (id),
  code text NOT NULL UNIQUE,
  name text NOT NULL,
  type text NOT NULL,
  status text NOT NULL DEFAULT 'active',
  trace_id text
);

CREATE TABLE IF NOT EXISTS organization.branch_moves (
  id uuid PRIMARY KEY,
  student_id uuid NOT NULL,
  to_branch_id uuid NOT NULL,
  status text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS people.students (
  id uuid PRIMARY KEY,
  school_id uuid NOT NULL,
  first_name text NOT NULL,
  last_name text NOT NULL,
  status text NOT NULL DEFAULT 'active',
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS people.guardians (
  id uuid PRIMARY KEY,
  name text NOT NULL,
  phone text,
  login text,
  status text NOT NULL DEFAULT 'active'
);

CREATE TABLE IF NOT EXISTS people.guardian_links (
  id uuid PRIMARY KEY,
  student_id uuid NOT NULL,
  guardian_id uuid NOT NULL,
  relation text NOT NULL,
  UNIQUE (student_id, guardian_id)
);

CREATE TABLE IF NOT EXISTS people.teachers (
  id uuid PRIMARY KEY,
  name text NOT NULL,
  status text NOT NULL DEFAULT 'active'
);

CREATE TABLE IF NOT EXISTS academics.years (
  id uuid PRIMARY KEY,
  name text NOT NULL UNIQUE,
  status text NOT NULL DEFAULT 'planned'
);

CREATE TABLE IF NOT EXISTS academics.grades (
  id uuid PRIMARY KEY,
  name text NOT NULL UNIQUE,
  sequence int NOT NULL
);

CREATE TABLE IF NOT EXISTS academics.subjects (
  id uuid PRIMARY KEY,
  name text NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS academics.classes (
  id uuid PRIMARY KEY,
  year_id uuid NOT NULL,
  grade_id uuid NOT NULL,
  name text NOT NULL,
  branch_id uuid NOT NULL
);

CREATE TABLE IF NOT EXISTS academics.class_subjects (
  id uuid PRIMARY KEY,
  class_id uuid NOT NULL,
  subject_id uuid NOT NULL,
  UNIQUE (class_id, subject_id)
);

CREATE TABLE IF NOT EXISTS assessment.attendance (
  id uuid PRIMARY KEY,
  student_id uuid NOT NULL,
  class_id uuid NOT NULL,
  day date NOT NULL,
  status text NOT NULL
);

CREATE TABLE IF NOT EXISTS assessment.marks (
  id uuid PRIMARY KEY,
  student_id uuid NOT NULL,
  class_subject_id uuid NOT NULL,
  score numeric NOT NULL,
  recorded_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS billing.fees (
  id uuid PRIMARY KEY,
  year_id uuid NOT NULL,
  name text NOT NULL,
  amount_cents int NOT NULL CHECK (amount_cents >= 0)
);

CREATE TABLE IF NOT EXISTS billing.invoices (
  id uuid PRIMARY KEY,
  student_id uuid NOT NULL,
  fee_id uuid NOT NULL,
  amount_cents int NOT NULL,
  status text NOT NULL DEFAULT 'open',
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS billing.payments (
  id uuid PRIMARY KEY,
  invoice_id uuid NOT NULL,
  amount_cents int NOT NULL CHECK (amount_cents > 0),
  method text NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS messaging.messages (
  id uuid PRIMARY KEY,
  audience text NOT NULL,
  body text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS audit.entries (
  id bigserial PRIMARY KEY,
  actor uuid,
  action text NOT NULL,
  entity text NOT NULL,
  entity_id text,
  at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS audit.backups (
  id uuid PRIMARY KEY,
  status text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS jobs.heartbeats (
  service text PRIMARY KEY,
  beat_at timestamptz NOT NULL
);
