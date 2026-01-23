"""
NORAD GP Element Sets Extraction Script

Extracts current GP (General Perturbations) element sets for active satellites
from Space-Track.org or Celestrak API.

Note: This uses Celestrak's public API which doesn't require authentication.
For Space-Track.org, you would need to register for credentials.
"""

import requests
import time
import pandas as pd
from datetime import datetime
import click
import os
import json

# Celestrak GP Data API (public, no auth required)
# Returns current GP element sets in JSON format
CELESTRAK_GP_URL = "https://celestrak.org/NORAD/elements/gp.php"


def extract_norad_gp_data(
    group: str = "active",
    format: str = "json",
    max_attempts: int = 3,
    sess: requests.Session = None
) -> list:
    """
    Extract GP element sets from Celestrak for a specific group.
    
    Args:
        group: Satellite group to fetch (e.g., 'active', 'stations', 'visual')
        format: Response format ('json', 'json-pretty', 'xml', 'csv')
        max_attempts: Maximum retry attempts
        sess: Optional requests session
    
    Returns:
        List of GP element dictionaries
    """
    sess = sess or requests.Session()
    
    params = {
        "GROUP": group,
        "FORMAT": format
    }
    
    for attempt in range(1, max_attempts + 1):
        try:
            print(f"[Attempt {attempt}] Fetching NORAD GP data for group: {group}", flush=True)
            response = sess.get(CELESTRAK_GP_URL, params=params, timeout=120)
            response.raise_for_status()
            
            data = response.json()
            print(f"✓ Successfully fetched {len(data)} GP element sets", flush=True)
            return data
            
        except requests.exceptions.RequestException as e:
            print(f"✗ Request failed on attempt {attempt}: {e}", flush=True)
            if attempt < max_attempts:
                time.sleep(5 * attempt)  # Exponential backoff
        except json.JSONDecodeError as e:
            print(f"✗ JSON decode error on attempt {attempt}: {e}", flush=True)
            if attempt < max_attempts:
                time.sleep(5)
    
    print("✗ Failed to fetch NORAD GP data after all attempts", flush=True)
    return []


def parse_gp_data(data_list: list) -> pd.DataFrame:
    """
    Parse GP element sets into a structured DataFrame.
    
    Extracts key orbital parameters from the GP data.
    """
    if not data_list:
        return pd.DataFrame()
    
    parsed_records = []
    
    for record in data_list:
        parsed_records.append({
            # Identifiers
            'object_name': record.get('OBJECT_NAME', ''),
            'object_id': record.get('OBJECT_ID', ''),  # International Designator
            'norad_cat_id': record.get('NORAD_CAT_ID', ''),
            
            # Classification
            'object_type': record.get('OBJECT_TYPE', ''),
            'classification_type': record.get('CLASSIFICATION_TYPE', ''),
            
            # Epoch & Element Set
            'epoch': record.get('EPOCH', ''),
            'element_set_no': record.get('ELEMENT_SET_NO', ''),
            
            # Orbital Elements (Mean Elements)
            'mean_motion': record.get('MEAN_MOTION', ''),
            'eccentricity': record.get('ECCENTRICITY', ''),
            'inclination': record.get('INCLINATION', ''),
            'ra_of_asc_node': record.get('RA_OF_ASC_NODE', ''),  # Right Ascension of Ascending Node
            'arg_of_pericenter': record.get('ARG_OF_PERICENTER', ''),
            'mean_anomaly': record.get('MEAN_ANOMALY', ''),
            
            # Derivatives
            'mean_motion_dot': record.get('MEAN_MOTION_DOT', ''),
            'mean_motion_ddot': record.get('MEAN_MOTION_DDOT', ''),
            'bstar': record.get('BSTAR', ''),  # Drag term
            
            # Revolution info
            'rev_at_epoch': record.get('REV_AT_EPOCH', ''),
            
            # Decay prediction (if available)
            'decay_date': record.get('DECAY_DATE', ''),
            
            # Apogee/Perigee (derived, if provided)
            'apoapsis': record.get('APOAPSIS', ''),
            'periapsis': record.get('PERIAPSIS', ''),
            'period': record.get('PERIOD', ''),  # Orbital period in minutes
            
            # Metadata
            'center_name': record.get('CENTER_NAME', 'EARTH'),
            'ref_frame': record.get('REF_FRAME', ''),
            'gp_id': record.get('GP_ID', ''),
            'tle_line0': record.get('TLE_LINE0', ''),
            'tle_line1': record.get('TLE_LINE1', ''),
            'tle_line2': record.get('TLE_LINE2', ''),
        })
    
    return pd.DataFrame(parsed_records)


def extract_norad_to_csv(
    output_path: str,
    group: str = "active",
    max_attempts: int = 3,
    sess: requests.Session = None
) -> str:
    """
    Extract NORAD GP data and save to CSV.
    
    Args:
        output_path: Full path to the output CSV file
        group: Satellite group ('active' for active satellites)
        max_attempts: Maximum retry attempts
        sess: Optional requests session
    
    Returns:
        Path to the saved CSV file
    """
    # Ensure output directory exists
    output_dir = os.path.dirname(output_path)
    if output_dir:
        try:
            os.makedirs(output_dir, exist_ok=True, mode=0o755)
            if not os.access(output_dir, os.W_OK):
                raise OSError(f"Directory not writable: {output_dir}")
            print(f"✓ Output directory {output_dir} ready", flush=True)
        except OSError as e:
            print(f"Warning: {e}. Trying fallback...", flush=True)
            os.makedirs(output_dir, exist_ok=True)
    
    # Extract data
    if sess is None:
        sess = requests.Session()
    
    data = extract_norad_gp_data(
        group=group,
        format="json",
        max_attempts=max_attempts,
        sess=sess
    )
    
    if not data:
        raise RuntimeError(f"No NORAD GP data extracted for group: {group}")
    
    # Parse and save
    df = parse_gp_data(data)
    df.to_csv(output_path, index=False)
    print(f"✓ NORAD GP data written to {output_path} ({len(df)} records)", flush=True)
    
    return output_path


@click.command()
@click.option("--output", required=True, help="Output CSV file path")
@click.option("--group", default="active", help="Satellite group (default: active)")
@click.option("--max-attempts", default=3, type=int, help="Max retry attempts")
def main(output, group, max_attempts):
    """Extract NORAD GP Element Sets for active satellites."""
    # Ensure data directories exist
    data_base = "/opt/airflow/data"
    for subdir in ["raw", "processed"]:
        dir_path = f"{data_base}/{subdir}"
        try:
            os.makedirs(dir_path, exist_ok=True, mode=0o755)
            print(f"✓ Directory {dir_path} ready", flush=True)
        except OSError:
            os.makedirs(dir_path, exist_ok=True)
    
    extract_norad_to_csv(output, group=group, max_attempts=max_attempts)


if __name__ == "__main__":
    main()
