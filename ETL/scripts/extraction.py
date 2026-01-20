import requests
import time
import pandas as pd
from datetime import date
from tqdm.auto import tqdm
import click
import re


# Initialize a session
sess = requests.Session()

# Set the target URL
target = 'https://www.unoosa.org/oosa/osoindex/waxs-search.json?criteria=%7B%22filters%22:%5B%5D,%22startAt%22:{startAt},%22sortings%22:%5B%7B%22fieldName%22:%22object.launch.dateOfLaunch_s1%22,%22dir%22:%22desc%22%7D%5D%7D'

def extract_data(target, batch_size, max_loops, max_attempts, sess):
    """
    Extract data in JSON format from a dynamic table at a target URL.

    Args:
        target (str): The target URL template with a placeholder for pagination (e.g., "{StartAt}").
        batch_size (int): Number of records to fetch per request.
        max_loops (int): Maximum number of pagination loops.
        max_attempts (int): Maximum number of retry attempts per request.
        sess (requests.Session): An active requests session for making HTTP requests.

    Returns:
        data_list (list): A list containing all the extracted records.
    """
    data_list = []
    n_loops = 0

    while n_loops < max_loops:
        n_loops += 1
        n_attempts = 0

        while n_attempts < max_attempts:
            try:
                # Format the URL for pagination
                batch_target = target.format(startAt=batch_size * (n_loops - 1))
                # Make the request
                batch_response = sess.get(batch_target)
                # Parse the results
                batch_result = batch_response.json().get('results')
                
                if not batch_result or len(batch_result) < batch_size:
                    data_list.extend(batch_result)
                    print(f"Fetched {len(data_list)} records.")
                    print("Reached end of data.")
                    return data_list

                data_list.extend(batch_result)
                print(f"Fetched {len(data_list)} records. Continuing.")
                break

            except requests.exceptions.RequestException as exception:
                n_attempts += 1
                print(f"Encountered exception: {exception}.")
                time.sleep(5)

        if n_attempts == max_attempts:
            print(f"Reached maximum number of retry attempts. ")
            return data_list

    print(f"Reached maximum number of loops.")
    return data_list

def normalize_date(value):
    """
    Normalize date strings to YYYY-MM-DD or return empty string.
    """
    if not value:
        return ""

    value = value.strip()

    # Match valid ISO date at start of string
    match = re.match(r"^\d{4}-\d{2}-\d{2}", value)
    if match:
        return match.group(0)

    return ""

def parse_and_format_data(data_list):
    """
    Parse and format a list containing JSON data into a Pandas DataFrame.

    Args:
        data_list (list): A list containing JSON data.

    Returns:
        df (pd.DataFrame): A DataFrame containing parsed and formatted JSON data.
    """
    # Convert the list into a DataFrame
    unparsed_df = pd.DataFrame(data_list)
    
    # Define a parsing function for individual records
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
    
    # Apply the parsing function to each row in the DataFrame and create new columns
    parsed_data = unparsed_df['values'].apply(parse_values)
    df = pd.DataFrame(parsed_data.tolist())
    
    return df


@click.command()
@click.option('--batch-size', default=15, type=int, help='Batch size for API requests')
@click.option('--max-loops', default=2000, type=int, help='Maximum number of pagination loops')
@click.option('--output', default=None, help='Output CSV file path (default: auto-generated with timestamp)')
def main(batch_size, max_loops, output):
    """Extract satellite data from UN OOSA API and save to CSV."""
    try:
        # Extract data from API
        print("Extracting data from UN OOSA API...")
        data_list = extract_data(target, batch_size, max_loops, 2, sess)
        
        if not data_list:
            print("No data extracted from API.")
            return
        
        # Parse and format data
        print("Parsing and formatting data...")
        df = parse_and_format_data(data_list)
        
        # Generate output filename if not provided
        if output is None:
            today = date.today()
            formatted_date = today.strftime("%m.%d.%Y")
            output = f"/opt/airflow/data/raw/UN_OuterSpaceObjectsIndex_{formatted_date}.csv"
        
        # Export to CSV
        print(f"Saving {len(df)} records to {output}...")
        df.to_csv(output, index=False)
        
        print(f"Data extraction completed successfully! Saved to {output}")
    except Exception as e:
        print(f"Error during data extraction: {e}")
        raise


#!/usr/bin/env python
# coding: utf-8

if __name__ == '__main__':
    main()