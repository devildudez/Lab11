def generate_report(self):
        """Сохраняем результаты экспериментов в JSON."""
        if not self.experiments_log:
            print("Нет данных для отчета")
            return None

        dataframe = pd.DataFrame(self.experiments_log)
        stats = dataframe.groupby("type").agg(
            total=("success", "count"),
            successful=("success", "sum"),
            average_duration=("duration", "mean"),
        )
        stats["success_rate"] = (
            stats["successful"] / stats["total"] * 100
        )

        total_experiments = int(len(dataframe))
        successful_experiments = int(dataframe["success"].sum())
        success_rate = (
            successful_experiments / total_experiments * 100
        )

        report = {
            "timestamp": datetime.now().isoformat(),
            "total_experiments": total_experiments,
            "successful_experiments": successful_experiments,
            "success_rate": success_rate,
            "experiment_details": dataframe.to_dict("records"),
            "statistics": stats.reset_index().to_dict("records"),
        }

        with open("chaos_report.json", "w", encoding="utf-8") as file:
            json.dump(report, file, indent=2, ensure_ascii=False, default=str)

        print("✅ Отчет сохранен в chaos_report.json")
        return report