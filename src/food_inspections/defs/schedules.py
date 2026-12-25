import dagster as dg

daily_schedule = dg.ScheduleDefinition(
    name="daily_refresh",
    cron_schedule="0 8 * * *",
    target=dg.AssetSelection.groups("dk_inspections", "uk_inspections", "fr_inspections"),
    execution_timezone="Europe/Copenhagen"
)