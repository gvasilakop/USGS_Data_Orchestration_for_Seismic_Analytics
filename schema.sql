-- Drop tables if they exist
DROP TABLE IF EXISTS events_fct;
DROP TABLE IF EXISTS contributor_dim;
DROP TABLE IF EXISTS location_dim;
DROP TABLE IF EXISTS scale_dim;
DROP TABLE IF EXISTS calendar_dim;

-- Create dimension tables with unique constraints

CREATE TABLE contributor_dim (
    contributor_id SERIAL PRIMARY KEY,   
    id_data_contributor_short VARCHAR(256),
    data_contributor_desc VARCHAR(256),
    CONSTRAINT uq_contributor UNIQUE (id_data_contributor_short, data_contributor_desc)
);

CREATE TABLE location_dim (
    loc_id SERIAL PRIMARY KEY,           
    location VARCHAR(256),
    region VARCHAR(256),
    CONSTRAINT uq_location UNIQUE (location, region)
);

CREATE TABLE scale_dim (
    scale_id SERIAL PRIMARY KEY,         
    magtype VARCHAR(256),
    magtype_fullname VARCHAR(256),
    description VARCHAR(256),
    CONSTRAINT uq_scale UNIQUE (magtype, magtype_fullname, description)
);

CREATE TABLE calendar_dim (
    date_id SERIAL PRIMARY KEY,          
    day INT,
    week INT,
    month INT,
    quarter INT,
    year INT,
    month_desc VARCHAR(256),
    full_date DATE UNIQUE
);

-- Create fact table
CREATE TABLE events_fct (
    id VARCHAR(256) PRIMARY KEY,
    longitude DECIMAL(12,6),
    latitude DECIMAL(12,6),
    depth_km DECIMAL(12,6),
    magnitude DECIMAL(12,6),
    updated TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    status VARCHAR(256),
    tsunami INT,
    significance_adj INT,
    num_of_stations DECIMAL(12,6),
    min_dist_to_station_degrees DECIMAL(12,6),
    arrival_time_residual_rms_sec DECIMAL(12,6),
    station_azimuthal_gap_degrees DECIMAL(12,6),
    km_to_location DECIMAL(12,6),
    contributor_id INT,
    updated_date_id INT,
    occured_date_id INT,
    scale_id INT,
    loc_id INT,
    
    -- Foreign keys
    CONSTRAINT fk_contributor FOREIGN KEY (contributor_id) REFERENCES contributor_dim(contributor_id),
    CONSTRAINT fk_updated_date FOREIGN KEY (updated_date_id) REFERENCES calendar_dim(date_id),
    CONSTRAINT fk_occured_date FOREIGN KEY (occured_date_id) REFERENCES calendar_dim(date_id),
    CONSTRAINT fk_scale FOREIGN KEY (scale_id) REFERENCES scale_dim(scale_id),
    CONSTRAINT fk_location FOREIGN KEY (loc_id) REFERENCES location_dim(loc_id)
);
