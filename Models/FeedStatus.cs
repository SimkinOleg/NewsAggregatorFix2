namespace NewsAggregator.Models;

/// <summary>Результат последней попытки подключения к RSS-источнику.</summary>
public sealed record FeedStatus(
    string SourceId,
    string SourceName,
    bool IsSuccess,
    string Message,
    DateTimeOffset CheckedAt);
