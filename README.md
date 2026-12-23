# Capture Moments — AWS-Powered Photographer Booking System

A full-stack, cloud-native photographer booking marketplace built with **Python, Flask, Boto3, HTML5, CSS3, and JavaScript**, architected for **Amazon DynamoDB, Amazon SNS, AWS IAM Roles & EC2 Instance Profiles, and Amazon EC2**.

---

## 1. Project Overview

**Capture Moments** connects clients seeking visual storytelling with verified independent photographers and studios across weddings, portraits, corporate summits, product campaigns, maternity/family sessions, fashion editorials, destination travel, and culinary shoots.

The application runs cleanly in two strictly separated runtime modes:
- **AWS Mode (`APP_MODE=aws`)** — Persists all data in **Amazon DynamoDB** (5 purpose-built tables with Global Secondary Indexes) and publishes lifecycle notifications through **Amazon SNS**, authenticating strictly via Boto3's default credential provider chain (IAM Role / EC2 Instance Profile).
- **Local Demo Mode (`APP_MODE=local`, or automatic fallback in `APP_MODE=auto`)** — Runs immediately without AWS credentials using atomic, thread-safe persistent JSON storage (`instance/demo_data.json`) and locally simulated SNS notifications that survive application restarts.

---

## 2. Problem Statement

> **Note:** The prompt supplied the template placeholder `[Enter Your Complete Problem Statement]`, so the following complete domain-specific problem statement was formulated specifically for **Capture Moments – AWS-Powered Photographer Booking System**.

Clients searching for reliable photographers across weddings, portraits, corporate events, product launches, and family milestones face fragmented discovery across social media, opaque package pricing, slow back-and-forth messaging, double-booked event dates, and missing booking confirmations. Meanwhile, independent photographers and studios lack a scalable cloud platform to showcase portfolios, publish transparent packages, manage availability calendars, track inquiries, respond to reviews, and automate client status notifications.

**Capture Moments** addresses these gaps with real-time slot conflict detection, transparent package comparison, role-based workspaces (Client, Photographer Studio, Admin & AWS Console), persistent DynamoDB storage, and event-driven Amazon SNS alerts.

---

## 3. Key Features

### Client Experience
- **Editorial Marketplace Discovery** — Filter verified studios by specialty, city, maximum starting price, shoot date availability, keyword search, shortlisted favorites, and sort order.
- **Curated Package Explorer (`/packages`)** — Compare fixed-scope packages across categories and jump straight into pre-selected booking flows.
- **Rich Studio Profiles (`/photographers/<id>`)** — Cover banners, studio bio, camera & lighting kit, interactive full-screen lightbox portfolio gallery (keyboard navigation), live monthly availability calendar, package breakdown, and verified client reviews.
- **Conflict-Free Booking Engine** — Server-side slot validation prevents overlapping `PENDING`/`CONFIRMED` bookings (`Full Day` blocks all slots; any slot blocks `Full Day`) and enforces studio-blocked dates.
- **Client Bookings Workspace (`/bookings`)** — Filter bookings by status, print clean receipts, reschedule dates/slots (with re-validation), cancel with reason, submit verified reviews after completed shoots, and browse the SNS notification feed.
- **Shortlist / Favorites** — Heart-toggle studios synced persistently per user.

### Photographer Studio Dashboard (`/studio`)
- Incoming booking management: **Confirm**, **Decline**, **Mark Completed**, or **Cancel** (each dispatches an SNS notification).
- Full **Service Package CRUD** (create, edit, delete, toggle popular badge; auto-recomputes studio `starting_price`).
- **Portfolio Manager** supporting real local image file uploads (`PNG/JPG/JPEG/WEBP`, up to 5 MB) or image URLs/static assets.
- **Availability Blocker** to block/unblock unavailable dates with studio reasons.
- **Studio Profile Editor** and **Review Replies**.

### Admin & AWS Operations Console (`/admin`)
- KPI overview cards + visual charts (**Bookings by Status** and **Revenue by Specialty**).
- Platform-wide booking oversight with status transitions and **CSV Export** (`/api/admin/bookings/export`).
- Photographer studio CRUD, **Verify / Feature** toggles (verifying fires `PHOTOGRAPHER_VERIFIED` SNS event).
- User account status management (activate/suspend) and review moderation.
- **AWS & SNS Monitor** showing active runtime mode, region, DynamoDB table health, SNS topic configuration, audit log filtering, and a **Send Test SNS Notification** utility.

---

## 4. Technology Stack

| Layer | Technology |
| --- | --- |
| Backend | Python 3.12+, Flask 3.1 (single-file `app.py`) |
| AWS SDK | Boto3 / Botocore (default IAM credential chain) |
| Frontend | HTML5, CSS3 (custom responsive editorial design system), Vanilla JavaScript |
| Database | Amazon DynamoDB (AWS mode) / `instance/demo_data.json` (Local demo mode) |
| Notifications | Amazon SNS (AWS mode) / Local simulated SNS log (Local demo mode) |
| Hosting | Amazon EC2 + Gunicorn + systemd |
| Security & Auth | AWS IAM Roles & EC2 Instance Profiles, `werkzeug.security` password hashing, HttpOnly SameSite session cookies |

---

## 5. Project Folder Structure

```text
capture-moments/
├── app.py                          # Single-file Flask backend (routes, REST APIs, DynamoDB, SNS, local demo mode)
├── requirements.txt                # Python dependencies
├── .env.example                    # Non-secret environment variable template
├── .gitignore
├── README.md
│
├── deploy/
│   ├── iam-policy.json             # Scoped least-privilege IAM policy for EC2 instance profile
│   ├── setup-aws.sh                # AWS CLI script to create DynamoDB tables & SNS topic
│   └── capture-moments.service     # systemd unit file for Gunicorn on Amazon EC2
│
├── templates/
│   ├── base.html                   # Shared navigation, footer, notification drawer, toast container
│   ├── index.html                  # Editorial landing page & quick search
│   ├── photographers.html          # Marketplace explorer with live filters
│   ├── photographer_detail.html    # Portfolio lightbox, packages, calendar, booking form, reviews
│   ├── packages.html               # Curated packages comparison page
│   ├── bookings.html               # Client bookings dashboard, receipts, reschedule/cancel/review modals
│   ├── studio.html                 # Photographer studio dashboard (CRUD packages, portfolio, availability)
│   ├── admin.html                  # Admin & AWS/SNS operations console
│   ├── auth.html                   # Split-screen Sign In & Registration (+ local demo quick-fill)
│   └── error.html                  # Branded 404/500 error page
│
├── static/
│   ├── css/
│   │   └── style.css               # Responsive editorial warm design system
│   ├── js/
│   │   └── script.js               # Interactive UI, API client, calendar, lightbox, dashboards
│   └── images/                     # Bespoke editorial photography assets + uploads/
│
└── instance/
    └── demo_data.json              # Persistent local demo store (auto-seeded on first local run)
```

---

## 6. Application Architecture

```mermaid
flowchart LR
    Browser["Web Browser (HTML5 / CSS3 / JS)"] -->|"HTTPS / REST JSON"| EC2["Amazon EC2 (Gunicorn + Flask app.py)"]
    EC2 -->|"IAM Instance Profile (No static keys)"| IAM["AWS IAM Role"]
    EC2 -->|"Boto3 CRUD + GSIs"| DDB[("Amazon DynamoDB (5 Tables)")]
    EC2 -->|"Boto3 sns.publish"| SNS["Amazon SNS Topic"]
    SNS --> Email["Email / SMS Subscribers"]
    EC2 -.->|"Local Demo Mode Fallback"| JSON[("instance/demo_data.json")]
```

---

## 7. DynamoDB Table Design

All table names are configurable via environment variables and use **On-Demand (`PAY_PER_REQUEST`)** billing.

| Table Name (Env Var) | Partition Key | Sort Key | Global Secondary Indexes | Purpose |
| --- | --- | --- | --- | --- |
| `CaptureMoments_Users` (`DYNAMODB_USERS_TABLE`) | `user_id` (S) | — | `email-index` (PK: `email`) | Clients, photographers, admins, password hashes, favorites |
| `CaptureMoments_Photographers` (`DYNAMODB_PHOTOGRAPHERS_TABLE`) | `photographer_id` (S) | — | `city-specialty-index` (PK: `city`, SK: `specialty`) | Studio profiles, gear, portfolios, packages, blocked dates, ratings |
| `CaptureMoments_Bookings` (`DYNAMODB_BOOKINGS_TABLE`) | `booking_id` (S) | — | `client-date-index` (PK: `client_id`, SK: `event_date`), `photographer-date-index` (PK: `photographer_id`, SK: `event_date`) | Booking lifecycle records, slot checks, receipts |
| `CaptureMoments_Reviews` (`DYNAMODB_REVIEWS_TABLE`) | `photographer_id` (S) | `review_id` (S) | — | Client star ratings, comments, studio replies |
| `CaptureMoments_Notifications` (`DYNAMODB_NOTIFICATIONS_TABLE`) | `notification_id` (S) | `created_at` (S) | `recipient-index` (PK: `recipient_id`, SK: `created_at`) | Audit trail of Amazon SNS and local simulated notifications |

`app.py` includes recursive `to_dynamo()` / `from_dynamo()` helpers to safely convert Python `float` ↔ DynamoDB `Decimal`.

---

## 8. IAM Role & Least-Privilege Policy

Never hardcode `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY`. Attach an IAM Role to your EC2 instance via an **Instance Profile**:

1. Open **IAM → Policies → Create policy → JSON**.
2. Paste [deploy/iam-policy.json](deploy/iam-policy.json), replacing `YOUR_AWS_ACCOUNT_ID` and region (`ap-south-1` if different).
3. Name it `CaptureMomentsAppPolicy`.
4. Open **IAM → Roles → Create role → AWS Service → EC2**.
5. Attach `CaptureMomentsAppPolicy` and name the role `CaptureMomentsEC2Role`.
6. Attach `CaptureMomentsEC2Role` to your EC2 instance (**Actions → Security → Modify IAM role**).

---

## 9. Amazon SNS Topic Configuration

Booking events automatically published via `sns.publish`:

- `BOOKING_CREATED` — Sent to both photographer and client with reference code & deposit estimate.
- `BOOKING_CONFIRMED` — Sent to client when studio confirms the booking.
- `BOOKING_DECLINED` — Sent to client when studio declines (with optional studio note).
- `BOOKING_RESCHEDULED` — Sent to both parties when date, slot, or venue changes.
- `BOOKING_CANCELLED` — Sent to counterparty on cancellation.
- `BOOKING_COMPLETED` — Sent to client inviting a verified review.
- `REVIEW_POSTED` — Sent to photographer when a new review arrives.
- `PHOTOGRAPHER_VERIFIED` — Sent to studio when admin grants verification badge.
- `SYSTEM_TEST` — Admin-triggered connectivity verification.

To create the topic and DynamoDB tables in one shot:

```bash
chmod +x deploy/setup-aws.sh
AWS_REGION=ap-south-1 NOTIFICATION_EMAIL=you@example.com ./deploy/setup-aws.sh
```

Then confirm the subscription email sent by AWS SNS.

---

## 10. Local Installation & Setup

```bash
# 1. Create virtual environment
python -m venv .venv

# 2. Activate virtual environment
# Windows PowerShell:
.venv\Scripts\Activate.ps1
# Linux / macOS:
source .venv/bin/activate

# 3. Install dependencies
pip install -r requirements.txt
```

---

## 11. Running the Application Locally

```bash
# Optional: copy non-secret env template
copy .env.example .env   # Windows
# cp .env.example .env   # Linux/macOS

python app.py
```

Open **http://127.0.0.1:5000**.

### Local Demo Accounts (Local Mode Only)
Quick-fill buttons are shown on `/auth` exclusively when running in Local Demo Mode (automatically hidden in AWS mode):

| Role | Email | Password |
| --- | --- | --- |
| Client | `aarav.mehta@example.com` | `Client@123` |
| Photographer | `ananya.kapoor@capturemoments.studio` | `Studio@123` |
| Admin | `admin@capturemoments.studio` | `Admin@123` |

---

## 12. AWS EC2 Deployment Steps

1. Launch an **Amazon Linux 2023** (or Ubuntu 22.04) `t3.small` EC2 instance.
2. Security Group inbound rules: allow **SSH (22)** from your IP, **HTTP (80)** / **HTTPS (443)** (and optionally **5000** for direct verification).
3. Attach the **`CaptureMomentsEC2Role`** IAM Instance Profile.
4. Run `deploy/setup-aws.sh` from a workstation with AWS CLI access to create the 5 DynamoDB tables and SNS topic.
5. SSH into EC2 and install dependencies:
   ```bash
   sudo dnf update -y
   sudo dnf install -y python3 python3-pip git nginx
   sudo mkdir -p /opt/capture-moments
   sudo chown ec2-user:ec2-user /opt/capture-moments
   # Copy project files to /opt/capture-moments
   cd /opt/capture-moments
   python3 -m venv .venv
   .venv/bin/pip install -r requirements.txt
   ```
6. Create `/opt/capture-moments/.env` with non-secret config (generate a strong `FLASK_SECRET_KEY`):
   ```env
   APP_MODE=aws
   AWS_REGION=ap-south-1
   CAPTURE_MOMENTS_USE_AWS=true
   FLASK_SECRET_KEY=<generated-64-char-random-hex>
   SNS_TOPIC_ARN=arn:aws:sns:ap-south-1:YOUR_AWS_ACCOUNT_ID:capture-moments-booking-notifications
   ```
7. Enable the systemd service:
   ```bash
   sudo cp deploy/capture-moments.service /etc/systemd/system/
   sudo systemctl daemon-reload
   sudo systemctl enable --now capture-moments
   sudo systemctl status capture-moments
   ```
8. Configure Nginx reverse proxy to forward port `80` → `http://127.0.0.1:5000` (and enable TLS via Certbot/ACM ALB).

---

## 13. Environment Variable Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `APP_MODE` | `auto` | `auto`, `local`, or `aws` |
| `AWS_REGION` | `ap-south-1` | Region for DynamoDB & SNS |
| `CAPTURE_MOMENTS_USE_AWS` | `false` | Hint to enable AWS probe in `auto` mode |
| `DYNAMODB_USERS_TABLE` | `CaptureMoments_Users` | Users table name |
| `DYNAMODB_PHOTOGRAPHERS_TABLE` | `CaptureMoments_Photographers` | Photographers table name |
| `DYNAMODB_BOOKINGS_TABLE` | `CaptureMoments_Bookings` | Bookings table name |
| `DYNAMODB_REVIEWS_TABLE` | `CaptureMoments_Reviews` | Reviews table name |
| `DYNAMODB_NOTIFICATIONS_TABLE` | `CaptureMoments_Notifications` | Notifications table name |
| `SNS_TOPIC_ARN` | *(empty)* | Target Amazon SNS Topic ARN |
| `FLASK_SECRET_KEY` | *(auto-generated in `instance/.flask_secret`)* | Session signing secret (set explicitly in prod) |
| `APP_CURRENCY` | `INR` | Currency display (`INR`, `USD`, `EUR`, `GBP`) |
| `PORT` | `5000` | HTTP server port |

---

## 14. Testing Instructions

```bash
# Check runtime mode and datastore health
curl http://127.0.0.1:5000/api/health

# Browse photographers & filter by specialty
curl "http://127.0.0.1:5000/api/photographers?category=Weddings"

# Check live studio availability
curl "http://127.0.0.1:5000/api/photographers/pho_01/availability?date=2027-01-15&slot=Evening"
```

End-to-end verification checks performed locally:
- All frontend pages (`/`, `/photographers`, `/photographers/pho_01`, `/packages`, `/auth`, `/bookings`, `/studio`, `/admin`) and static assets load with HTTP 200.
- Full CRUD workflows tested: user registration/login, favorites toggle, package CRUD, blocked date management, portfolio addition, booking creation, double-booking conflict rejection (HTTP 409), reschedule, confirm, complete, cancel, review creation & reply, admin verification & CSV export, and SNS simulated notifications.
- Persistence verified across full application restarts using `instance/demo_data.json`.
- **Important AWS Verification Note:** Live AWS DynamoDB & SNS resources were **not** executed from this local machine because no AWS account/IAM environment was attached. AWS integration code, IAM policy, setup script, and error handling (`AccessDeniedException`, `ResourceNotFoundException`, `NoCredentialsError`) are implemented and ready for deployment once provisioned on AWS.
