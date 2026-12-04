## ADDED Requirements

### Requirement: Schema application holds a lock no other service holds

The lock that serializes schema application SHALL be a key that no other Ratatoskr service holds
in the shared database. Schema application SHALL NOT wait while another service holds any of its
own advisory-lock keys.

#### Scenario: Another service holds its keys
- **WHEN** another session in the same database holds every single-`bigint` advisory-lock key the
  other Ratatoskr services use, and this service applies its schema
- **THEN** the schema application completes without waiting for that session
