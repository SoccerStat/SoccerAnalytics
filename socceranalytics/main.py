from socceranalytics.all_items.all_teams import AllTeams
from socceranalytics.by_season_data.fill_position_team_player import TeamPlayer
from socceranalytics.misc.points_deductions import PointsDeductions
from socceranalytics.performance.teams_performance import TeamsPerformance
from socceranalytics.performance.players_performance import PlayersPerformance

from socceranalytics.postgres.postgres_querying import PostgresQuerying

from socceranalytics.data.paths import Config

from socceranalytics.utils.entity_embedding import embed_table
from socceranalytics.utils.utils import get_ti, parse_args
from socceranalytics.utils.logging import log


def run(args):
    env = args.env
    min_season = args.min_season
    max_season = args.max_season
    update_points_deductions = args.update_points_deductions
    update_teams_performance = args.update_teams_performance
    update_understat_table = args.update_understat_table
    update_players_performance = args.update_players_performance

    if not max_season:
        max_season = min_season

    if min_season > max_season:
        log("min_season must be less than max_season.", exception=True)

    start_time = get_ti()

    Config.load_env_files(args.env)
    log(f"----- {env} environment -----")

    db = PostgresQuerying()

    embed_table(db=db, schema="upper", table="player", name_col="name")
    embed_table(db=db, schema="upper", table="club", name_col="name")
    embed_table(db=db, schema="upper", table="championship", name_col="name")
    embed_table(db=db, schema="upper", table="continental_cup", name_col="name")
    embed_table(db=db, schema="upper", table="domestic_cup", name_col="name")

    if update_points_deductions:
        teams_points_deductions = PointsDeductions(db)
        teams_points_deductions.process_points_deductions_table(min_season, max_season)

    if update_teams_performance:
        teams_performance = TeamsPerformance(db)
        teams_performance.process_performance_table(min_season, max_season)
        if update_understat_table:
            teams_performance.process_understat_table(min_season, max_season)
        teams_performance.process_mapping_clubs_table()

        all_teams = AllTeams(db)
        all_teams.process_all_teams_table()

    if update_players_performance:
        players_performance = PlayersPerformance(db)
        players_performance.process_performance_table(min_season, max_season)

        team_player = TeamPlayer(db)
        team_player.update_team_player_table(min_season, max_season)

    db.close()

    end_time = get_ti()
    log(f"--- {end_time - start_time} ---")
    log("Finished!")


def main():
    args = parse_args()
    run(args)


if __name__ == "__main__":
    main()
