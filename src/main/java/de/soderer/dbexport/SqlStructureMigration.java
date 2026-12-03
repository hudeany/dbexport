package de.soderer.dbexport;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.nio.file.InvalidPathException;
import java.nio.file.Paths;

import de.soderer.utilities.db.SqlDdlMergeGenerator;
import de.soderer.utilities.db.SqlDdlMigrationGenerator;

/**
 * Generates a SQL migration or merge script from two SQL DDL files, which describe the source and the destination
 * database structure (e.g. created by a structure export with format SQL). Used by the GUI dialog, the command line
 * mode "sqlmigration" and the console menu.
 */
public class SqlStructureMigration {
	private SqlStructureMigration() {
		// Utility class
	}

	/**
	 * Checks the files and writes the migration or merge script.
	 *
	 * @param sourceFile      SQL DDL file of the current (source) database structure
	 * @param destinationFile SQL DDL file of the desired (destination) database structure
	 * @param outputFile      SQL file to write the generated script to (an existing file is replaced)
	 * @param merge           true for a merge script, false for a migration script
	 * @param sortBySchema    true to output the schemas in alphabetical order
	 * @param sortByTable     true to output the tables within each schema in alphabetical order
	 * @param sortByColumn    true to output the columns within each table in alphabetical order
	 * @throws DbExportException if a file is missing or the output file is one of the input files
	 * @throws Exception         if reading, parsing or writing fails
	 */
	public static void generate(final File sourceFile, final File destinationFile, final File outputFile, final boolean merge, final boolean sortBySchema, final boolean sortByTable, final boolean sortByColumn) throws Exception {
		checkFiles(sourceFile, destinationFile, outputFile);

		try (FileInputStream sourceStream = new FileInputStream(sourceFile);
				FileInputStream destinationStream = new FileInputStream(destinationFile);
				FileOutputStream outputStream = new FileOutputStream(outputFile)) {
			if (merge) {
				SqlDdlMergeGenerator.merge(sourceStream, destinationStream, outputStream, sortBySchema, sortByTable, sortByColumn);
			} else {
				SqlDdlMigrationGenerator.diff(sourceStream, destinationStream, outputStream, sortBySchema, sortByTable, sortByColumn);
			}
		}
	}

	/**
	 * Checks the files before anything is written, so e.g. an input file is never overwritten by the output.
	 *
	 * @param sourceFile      SQL DDL file of the source database structure
	 * @param destinationFile SQL DDL file of the destination database structure
	 * @param outputFile      SQL file to write the generated script to
	 * @throws DbExportException if a check fails
	 */
	public static void checkFiles(final File sourceFile, final File destinationFile, final File outputFile) throws DbExportException {
		if (sourceFile == null || !sourceFile.isFile()) {
			throw new DbExportException("Source file does not exist: " + (sourceFile == null ? "" : sourceFile.getAbsolutePath()));
		} else if (destinationFile == null || !destinationFile.isFile()) {
			throw new DbExportException("Destination file does not exist: " + (destinationFile == null ? "" : destinationFile.getAbsolutePath()));
		} else if (outputFile == null) {
			throw new DbExportException("Output file is missing");
		} else if (outputFile.isDirectory()) {
			throw new DbExportException("Output file is a directory: " + outputFile.getAbsolutePath());
		} else if (outputFile.getAbsoluteFile().getParentFile() != null && !outputFile.getAbsoluteFile().getParentFile().isDirectory()) {
			throw new DbExportException("Output directory does not exist: " + outputFile.getAbsoluteFile().getParent());
		} else if (isSameFile(outputFile, sourceFile) || isSameFile(outputFile, destinationFile)) {
			throw new DbExportException("Output file must not be one of the input files: " + outputFile.getAbsolutePath());
		}
	}

	/**
	 * Compares two files after normalization of their paths.
	 *
	 * @param file1 first file
	 * @param file2 second file
	 * @return true if both denote the same file
	 */
	public static boolean isSameFile(final File file1, final File file2) {
		if (file1 == null || file2 == null) {
			return false;
		}
		try {
			return Paths.get(file1.getPath()).toAbsolutePath().normalize().equals(Paths.get(file2.getPath()).toAbsolutePath().normalize());
		} catch (@SuppressWarnings("unused") final InvalidPathException e) {
			return file1.getAbsolutePath().equals(file2.getAbsolutePath());
		}
	}
}
