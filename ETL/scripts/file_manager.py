import os
import glob
import click


def cleanup_old_csv_files(output_dir='/opt/airflow/data/raw', max_files=2, pattern='UN_OuterSpaceObjectsIndex_*.csv'):
    """
    Delete the oldest CSV files, keeping only the most recent ones.
    
    Args:
        output_dir (str): Directory to search for CSV files.
        max_files (int): Maximum number of CSV files to keep.
        pattern (str): Glob pattern to match CSV files.
    
    Returns:
        dict: Summary of cleanup operation with files kept and deleted.
    """
    # Find all matching CSV files
    full_pattern = os.path.join(output_dir, pattern)
    csv_files = glob.glob(full_pattern)
    
    summary = {
        'total_files_found': len(csv_files),
        'files_kept': [],
        'files_deleted': [],
        'max_files': max_files
    }
    
    if len(csv_files) <= max_files:
        print(f"Found {len(csv_files)} CSV files. No cleanup needed (max: {max_files}).")
        summary['files_kept'] = [os.path.basename(f) for f in csv_files]
        return summary
    
    # Sort by modification time (oldest first)
    csv_files.sort(key=lambda x: os.path.getmtime(x))
    
    # Identify files to keep and delete
    files_to_keep = csv_files[-max_files:]
    files_to_delete = csv_files[:-max_files]
    
    # Delete oldest files
    for file_path in files_to_delete:
        try:
            os.remove(file_path)
            filename = os.path.basename(file_path)
            print(f"✓ Deleted: {filename}")
            summary['files_deleted'].append(filename)
        except Exception as e:
            print(f"✗ Error deleting {file_path}: {e}")
    
    # Print kept files
    summary['files_kept'] = [os.path.basename(f) for f in files_to_keep]
    for file_path in files_to_keep:
        print(f"✓ Kept: {os.path.basename(file_path)}")
    
    print(f"\nCleanup complete: Deleted {len(files_to_delete)}, Kept {len(files_to_keep)}")
    return summary


@click.command()
@click.option('--output-dir', default='/opt/airflow/data/raw', help='Directory containing CSV files (default: /opt/airflow/data/raw)')
@click.option('--max-files', default=2, type=int, help='Maximum number of CSV files to keep (default: 2)')
@click.option('--pattern', default='UN_OuterSpaceObjectsIndex_*.csv', 
              help='Glob pattern to match CSV files')
@click.option('--dry-run', is_flag=True, help='Show what would be deleted without actually deleting')
def main(output_dir, max_files, pattern, dry_run):
    """Manage CSV file storage by keeping only the most recent files."""
    try:
        if dry_run:
            print("DRY RUN MODE - No files will be deleted\n")
        
        # Find matching files
        full_pattern = os.path.join(output_dir, pattern)
        csv_files = glob.glob(full_pattern)
        
        if not csv_files:
            print(f"No CSV files matching pattern '{pattern}' found in {output_dir}")
            return
        
        print(f"Found {len(csv_files)} CSV file(s) matching pattern: {pattern}\n")
        
        # Sort by modification time
        csv_files.sort(key=lambda x: os.path.getmtime(x))
        
        # Show all files sorted by date
        print("Files (oldest to newest):")
        for i, file_path in enumerate(csv_files, 1):
            mtime = os.path.getmtime(file_path)
            mod_date = __import__('datetime').datetime.fromtimestamp(mtime).strftime('%Y-%m-%d %H:%M:%S')
            filename = os.path.basename(file_path)
            marker = "→ DELETE" if i <= len(csv_files) - max_files else "→ KEEP"
            print(f"  {i}. {filename} ({mod_date}) {marker}")
        
        if dry_run:
            print("\nDry run complete. No files were deleted.")
            return
        
        # Perform cleanup
        print("\nPerforming cleanup...\n")
        cleanup_old_csv_files(output_dir, max_files, pattern)
        
    except Exception as e:
        print(f"Error during file management: {e}")
        raise


if __name__ == '__main__':
    main()
