-- API operations blocked for a queue. 'all' blocks every operation.
CREATE TABLE IF NOT EXISTS queue_block
(
  queue_name text NOT NULL,
  operation text NOT NULL,
  PRIMARY KEY (queue_name, operation),
  CONSTRAINT queue_block_queue_name_fkey
    FOREIGN KEY (queue_name) REFERENCES queue (name) ON DELETE CASCADE,
  CONSTRAINT queue_block_operation_check
    CHECK (operation IN ('all', 'submit', 'cancel', 'preempt', 'reprioritize'))
);
