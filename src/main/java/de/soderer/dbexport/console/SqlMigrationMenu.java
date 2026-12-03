package de.soderer.dbexport.console;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import de.soderer.console.ConsoleMenu;
import de.soderer.console.ConsoleUtilities;
import de.soderer.console.ConsoleUtilities.TextColor;
import de.soderer.console.SimpleConsoleInput;
import de.soderer.dbexport.DbExport;
import de.soderer.dbexport.DbExportException;
import de.soderer.dbexport.SqlStructureMigration;
import de.soderer.utilities.FileUtilities;
import de.soderer.utilities.StringUtilities;
import de.soderer.utilities.Utilities;

/**
 * Console menu to generate a SQL migration or merge script from two SQL DDL files, which describe the source and the
 * destination database structure (e.g. created by a structure export with format SQL).
 */
public class SqlMigrationMenu extends ConsoleMenu {
	private File sourceFile = null;
	private File destinationFile = null;
	private File outputFile = null;
	private boolean merge = false;
	private boolean sortBySchema = false;
	private boolean sortByTable = false;
	private boolean sortByColumn = false;

	/**
	 * Creates the menu.
	 *
	 * @param parentMenu the parent menu
	 * @throws Exception if the menu cannot be created
	 */
	public SqlMigrationMenu(final ConsoleMenu parentMenu) throws Exception {
		super(parentMenu, "SQL structure migration / merge");
	}

	/**
	 * Shows the menu in a loop until the user leaves it or the script was generated.
	 *
	 * @return 0 to return to the parent menu
	 * @throws Exception if the console input or output fails
	 */
	@Override
	public int show() throws Exception {
		try {
			ConsoleUtilities.clearScreen();
			ConsoleUtilities.printBoxed(DbExport.APPLICATION_NAME + " (v" + DbExport.VERSION.toString() + ")");
			System.out.println();
			System.out.println("SQL structure migration / merge");
			System.out.println();
			printMessages();

			while (true) {
				while (sourceFile == null) {
					sourceFile = readExistingFile("Please enter source SQL DDL filepath (current database structure, Blank => Cancel)");
					if (sourceFile == null) {
						getParentMenu().getMessages().add("Canceled by user");
						return 0;
					}
				}

				while (destinationFile == null) {
					destinationFile = readExistingFile("Please enter destination SQL DDL filepath (desired database structure, Blank => Cancel)");
					if (destinationFile == null) {
						getParentMenu().getMessages().add("Canceled by user");
						return 0;
					}
				}

				while (outputFile == null) {
					System.out.println();
					System.out.println("Please enter output SQL filepath for the generated script (Blank => Cancel)");
					String choice = new SimpleConsoleInput().withPrompt(" > ").readInput();
					choice = choice == null ? "" : choice.trim();
					if (StringUtilities.isBlank(choice)) {
						getParentMenu().getMessages().add("Canceled by user");
						return 0;
					}
					final File file = new File(Utilities.replaceUsersHome(choice));
					if (!FileUtilities.isValidFilePath(choice)) {
						System.out.println(ConsoleUtilities.getAnsiColoredText("Not a valid filepath", TextColor.Light_red));
					} else if (SqlStructureMigration.isSameFile(file, sourceFile) || SqlStructureMigration.isSameFile(file, destinationFile)) {
						System.out.println(ConsoleUtilities.getAnsiColoredText("Output file must not be one of the input files", TextColor.Light_red));
					} else {
						outputFile = file;
					}
				}

				ConsoleUtilities.clearScreen();
				ConsoleUtilities.printBoxed(DbExport.APPLICATION_NAME + " (v" + DbExport.VERSION.toString() + ")");
				System.out.println();
				System.out.println("Change parameters or start generation of the " + (merge ? "merge" : "migration") + " script");
				System.out.println();
				printMessages();

				final int bulletSize = 20;
				final int nameSize = 40;

				final List<String> autoCompletionStrings = new ArrayList<>();
				autoCompletionStrings.add("");

				System.out.println("  " + Utilities.rightPad("source)", bulletSize) + " " + Utilities.rightPad("Source SQL file:", nameSize) + sourceFile.getAbsolutePath());
				autoCompletionStrings.add("source");
				System.out.println("  " + Utilities.rightPad("destination)", bulletSize) + " " + Utilities.rightPad("Destination SQL file:", nameSize) + destinationFile.getAbsolutePath());
				autoCompletionStrings.add("destination");
				System.out.println("  " + Utilities.rightPad("output)", bulletSize) + " " + Utilities.rightPad("Output SQL file:", nameSize) + outputFile.getAbsolutePath()
						+ (outputFile.exists() ? ConsoleUtilities.getAnsiColoredText(" (exists, will be replaced)", TextColor.Light_red) : ""));
				autoCompletionStrings.add("output");
				System.out.println("  " + Utilities.rightPad("merge)", bulletSize) + " " + Utilities.rightPad("Merge script instead of migration script:", nameSize) + merge);
				autoCompletionStrings.add("merge");
				System.out.println("  " + Utilities.rightPad("sortbyschema)", bulletSize) + " " + Utilities.rightPad("Sort by schema name:", nameSize) + sortBySchema);
				autoCompletionStrings.add("sortbyschema");
				System.out.println("  " + Utilities.rightPad("sortbytable)", bulletSize) + " " + Utilities.rightPad("Sort by table name:", nameSize) + sortByTable);
				autoCompletionStrings.add("sortbytable");
				System.out.println("  " + Utilities.rightPad("sortbycolumn)", bulletSize) + " " + Utilities.rightPad("Sort by column name:", nameSize) + sortByColumn);
				autoCompletionStrings.add("sortbycolumn");

				System.out.println();
				System.out.println("  " + Utilities.rightPad("reset)", bulletSize) + " " + "Reset data");
				autoCompletionStrings.add("reset");
				System.out.println("  " + Utilities.rightPad("params)", bulletSize) + " " + "Print parameters for later use");
				autoCompletionStrings.add("params");
				System.out.println("  " + Utilities.rightPad("start)", bulletSize) + " " + "Start generation");
				autoCompletionStrings.add("start");
				System.out.println("  " + Utilities.rightPad("cancel)", bulletSize) + " " + "Cancel");
				autoCompletionStrings.add("cancel");

				String choice = new SimpleConsoleInput().withAutoCompletionStrings(autoCompletionStrings).withPrompt(" > ").readInput();
				choice = choice == null ? "" : choice.trim();
				if (StringUtilities.isBlank(choice) || "cancel".equalsIgnoreCase(choice)) {
					getParentMenu().getMessages().add("Canceled by user");
					return 0;
				} else if ("source".equalsIgnoreCase(choice)) {
					sourceFile = null;
				} else if ("destination".equalsIgnoreCase(choice)) {
					destinationFile = null;
				} else if ("output".equalsIgnoreCase(choice)) {
					outputFile = null;
				} else if ("merge".equalsIgnoreCase(choice)) {
					merge = !merge;
				} else if ("sortbyschema".equalsIgnoreCase(choice)) {
					sortBySchema = !sortBySchema;
				} else if ("sortbytable".equalsIgnoreCase(choice)) {
					sortByTable = !sortByTable;
				} else if ("sortbycolumn".equalsIgnoreCase(choice)) {
					sortByColumn = !sortByColumn;
				} else if ("reset".equalsIgnoreCase(choice)) {
					sourceFile = null;
					destinationFile = null;
					outputFile = null;
					merge = false;
					sortBySchema = false;
					sortByTable = false;
					sortByColumn = false;
				} else if ("params".equalsIgnoreCase(choice)) {
					String params = "sqlmigration";
					params += " " + DbExport.quoteCommandLineArgument(sourceFile.getAbsolutePath());
					params += " " + DbExport.quoteCommandLineArgument(destinationFile.getAbsolutePath());
					params += " " + DbExport.quoteCommandLineArgument(outputFile.getAbsolutePath());
					if (merge) {
						params += " -merge";
					}
					if (sortBySchema) {
						params += " -sortbyschema";
					}
					if (sortByTable) {
						params += " -sortbytable";
					}
					if (sortByColumn) {
						params += " -sortbycolumn";
					}
					getParentMenu().getMessages().add("Parameters: " + params);
					return 0;
				} else if ("start".equalsIgnoreCase(choice)) {
					try {
						SqlStructureMigration.generate(sourceFile, destinationFile, outputFile, merge, sortBySchema, sortByTable, sortByColumn);
						getParentMenu().getMessages().add((merge ? "Merge DDL" : "Migration script") + " written to file '" + outputFile.getAbsolutePath() + "'");
						return 0;
					} catch (final DbExportException e) {
						getErrors().add(e.getMessage());
					} catch (final Exception e) {
						getErrors().add(e.getClass().getSimpleName() + ": " + e.getMessage());
					}
				} else {
					System.out.println(ConsoleUtilities.getAnsiColoredText("Invalid selection: " + choice, TextColor.Light_red));
				}
			}
		} catch (final Exception e) {
			e.printStackTrace();
			System.exit(1);
			return 0;
		}
	}

	/**
	 * Reads the path of an existing file.
	 *
	 * @param prompt text shown before the input
	 * @return the file, or null if the input was blank (cancel)
	 * @throws Exception if the console input fails
	 */
	private static File readExistingFile(final String prompt) throws Exception {
		while (true) {
			System.out.println();
			System.out.println(prompt);
			String choice = new SimpleConsoleInput().withPrompt(" > ").readInput();
			choice = choice == null ? "" : choice.trim();
			if (StringUtilities.isBlank(choice)) {
				return null;
			}
			final File file = new File(Utilities.replaceUsersHome(choice));
			if (!FileUtilities.isValidFilePath(choice)) {
				System.out.println(ConsoleUtilities.getAnsiColoredText("Not a valid filepath", TextColor.Light_red));
			} else if (!file.isFile()) {
				System.out.println(ConsoleUtilities.getAnsiColoredText("File does not exist", TextColor.Light_red));
			} else {
				return file;
			}
		}
	}
}
