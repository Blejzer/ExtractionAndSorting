# Instructor import

Step one adds instructor extraction, a searchable directory at `/instructors`,
instructor profiles with events taught, and instructor rosters on event pages.
Evaluations and instructor statistics are outside this change.

Upload a Master Tracer workbook through Import. The existing `tableInst` table
uses the same `Name and Last Name` header as country tables. Empty and TOTAL rows
are ignored. Names are enriched from `ParticipantsLista` and `ParticipantsList`
using the existing participant name matching. Position, organization, email,
phone and country can also come directly from columns in `tableInst`.
Instructors are kept separate from participants, facilitators and technicians.
An instructor can still be a participant when also listed in a country table.

Review and edit instructors in the import preview before uploading. Only names
are mandatory. Workbooks without `tableInst` continue to import normally.
For an event that already exists, choose **Import instructors only** in the
preview. This adds to the instructor roster, preserving event details and
participant attendance. Repeating that action does not duplicate the links.

Profiles live in `instructors`; events store their IDs in `instructors`.
IDs are deterministic UUIDs from the case/whitespace normalized name and country.
Accents remain significant. Matching name and country reuse a profile across
events. Blank fields do not erase previously stored contact information.
Different or newly supplied countries produce separate profiles; review the
country consistently when reimporting. Same-name instructors from the same
country currently share a profile. A future identity review workflow may be
needed if such a collision occurs.

MongoDB's built-in `_id` index enforces instructor uniqueness. Imports use the
existing transaction for instructor profiles, participant records and events.
Legacy events default to an empty instructor roster; existing attendance is
not automatically classified as instructors.

## Reference layouts

PFE26M5 is the reference format for future workbooks. Its instructor roster is
`Participants!tableInst` (`A46:K49`, two populated names). Instructor profiles
are enriched from `MAIN ONLINE!ParticipantsList` (`B2:AG32`). This format has
separate `Unit` and `Position` columns. Its `ParticipantsLista` table is on the
sheet named `ParticpantsList` (`B2:H23`). Tables are found by their names, so
sheet spelling, capitalization and row offsets do not need to be fixed.

PFE25M1 remains supported: `tableInst` contains six instructor names, with the
lookup tables on `Main Online` and `Participants List`.

Both supplied samples passed structure validation and read-only parsing.
PFE26M5 leaves the instructors' Country cells blank; those values stay empty
for review, while their positions, organizations and contact details come from
MAIN ONLINE. Missing cells never become the text `None` or `nan` in instructor
profiles. A country in ParticipantsLista is also used when MAIN ONLINE has no
country for the instructor.

Original sample workbooks are retained locally as ignored attachments, without
being committed. Regression tests reproduce their relevant layouts using
fictional data, including the suffix in an instructor surname, blank rows and
separate facilitator and technician tables. Real-file verification disables
database writes and external translation.
