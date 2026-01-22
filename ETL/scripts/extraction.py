import requests
import time
import pandas as pd
from datetime import date
from tqdm.auto import tqdm
import click
import re
import os

# Initialize a session
sess = requests.Session()

# URL template
target = 'https://www.unoosa.org/oosa/osoindex/waxs-search.json?criteria=%7B%22filters%22:%5B%5D,%22startAt%22:{startAt},%22sortings%22:%5B%7B%22fieldName%22:%22object.launch.dateOfLaunch_s1%22,%22dir%22:%22desc%22%7D%5D%7D'

def extract_data(target, batch_size, max_loops, max_attempts=3, sess=None):
    sess = sess or requests.Session()
    data_list = []
    n_loops = 0

    while n_loops < max_loops:
        n_loops += 1
        n_attempts = 0

        while n_attempts < max_attempts:
            try:
                batch_target = target.format(startAt=batch_size * (n_loops - 1))
                batch_response = sess.get(batch_target)
                batch_result = batch_response.json().get('results', [])

                data_list.extend(batch_result)
                print(f"[Loop {n_loops}] Fetched {len(batch_result)} records; total: {len(data_list)}", flush=True)

                # Break if fewer records than batch_size → reached end
                if len(batch_result) < batch_size:
                    print("Reached end of data.", flush=True)
                    return data_list
                break
            except requests.exceptions.RequestException as e:
                n_attempts += 1
                print(f"Exception on attempt {n_attempts}: {e}. Retrying...", flush=True)
                time.sleep(5)

        if n_attempts == max_attempts:
            print(f"Reached maximum retry attempts. Stopping extraction.", flush=True)
            return data_list

    print("Reached maximum loops.", flush=True)
    return data_list


def normalize_date(value):
    if not value:
        return ""
    match = re.match(r"^\d{4}-\d{2}-\d{2}", value.strip())
    return match.group(0) if match else ""


def parse_and_format_data(data_list):
    unparsed_df = pd.DataFrame(data_list)

    def parse_values(data):
        return {
            'id': data.get('object.internationalDesignator_s1', ''),
            'name': data.get('object.nameOfSpaceObjectIno_s1', ''),
            'state': data.get('object.launch.stateOfRegistry_s1', ''),
            'launchdate': normalize_date(data.get('object.launch.dateOfLaunch_s1', '')),
            'unregistered': data.get('object.unRegistration.unRegistered_s1', ''),
            'status': data.get('en#object.status.objectStatus_s1', ''),
            'decaydate': normalize_date(data.get('object.status.dateOfDecay_s1', ''))
        }

    parsed_data = unparsed_df['values'].apply(parse_values)
    return pd.DataFrame(parsed_data.tolist())


def extract_to_csv(output_path, batch_size=15, max_loops=2000, max_attempts=3, sess=None):
    """
    Extract data and save to CSV, ensuring the output directory exists.
    
    Args:
        output_path (str): Full path to the CSV file.
        batch_size (int): Number of records per request.
        max_loops (int): Maximum number of pagination loops.
        max_attempts (int): Maximum number of retry attempts per request.
        sess (requests.Session): Optional session object.
    
    Returns:
        str: Path to the saved CSV file.
    """
    # Ensure the parent folder exists with proper permissions
    output_dir = os.path.dirname(output_path)
    if not output_dir:
        output_dir = "."
    
    try:
        os.makedirs(output_dir, exist_ok=True, mode=0o755)
        # Verify directory exists and is writable
        if not os.path.exists(output_dir):
            raise OSError(f"Directory was not created: {output_dir}")
        if not os.access(output_dir, os.W_OK):
            raise OSError(f"Directory exists but is not writable: {output_dir}")
        print(f"✓ Output directory {output_dir} exists and is writable", flush=True)
    except OSError as e:
        print(f"Warning: Could not create directory {output_dir} with mode: {e}", flush=True)
        # Try to create parent directories if needed (without mode parameter)
        try:
            os.makedirs(output_dir, exist_ok=True)
            if os.path.exists(output_dir) and os.access(output_dir, os.W_OK):
                print(f"✓ Output directory {output_dir} created successfully (fallback)", flush=True)
            else:
                raise OSError(f"Directory {output_dir} still not accessible after fallback creation")
        except Exception as e2:
            print(f"✗ Failed to create directory {output_dir}: {e2}", flush=True)
            raise

    # Use the provided session or create a new one
    if sess is None:
        import requests
        sess = requests.Session()

    records = extract_data(
        target=target,
        batch_size=batch_size,
        max_loops=max_loops,
        max_attempts=max_attempts,
        sess=sess
    )

    if not records:
        raise RuntimeError("No data extracted")

    df = parse_and_format_data(records)
    df.to_csv(output_path, index=False)
    print(f"Data written to {output_path}", flush=True)
    return output_path


@click.command()
@click.option("--output", required=True)
@click.option("--batch-size", default=15)
@click.option("--max-loops", default=2000)
def main(output, batch_size, max_loops):
    # Ensure data directories exist before starting extraction
    data_base = "/opt/airflow/data"
    for subdir in ["raw", "processed"]:
        dir_path = f"{data_base}/{subdir}"
        try:
            os.makedirs(dir_path, exist_ok=True, mode=0o755)
            # Verify directory exists and is writable
            if not os.path.exists(dir_path):
                raise OSError(f"Failed to create directory: {dir_path}")
            if not os.access(dir_path, os.W_OK):
                raise OSError(f"Directory exists but is not writable: {dir_path}")
            print(f"✓ Directory {dir_path} exists and is writable", flush=True)
        except OSError as e:
            print(f"✗ Error with directory {dir_path}: {e}", flush=True)
            # Try without mode parameter as fallback
            try:
                os.makedirs(dir_path, exist_ok=True)
                print(f"✓ Directory {dir_path} created (fallback method)", flush=True)
            except Exception as e2:
                print(f"✗ Failed to create {dir_path} even with fallback: {e2}", flush=True)
                raise
    
    extract_to_csv(output, batch_size, max_loops)


if __name__ == '__main__':
    main()
