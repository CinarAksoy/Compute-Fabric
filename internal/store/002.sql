ALTER TABLE attempts ADD COLUMN selected_gpu_id text;
ALTER TABLE attempts ADD CONSTRAINT selected_gpu_id_format CHECK (selected_gpu_id IS NULL OR selected_gpu_id ~ '^GPU-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$');
