package killrvideo.kafka.models;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Set;

@JsonIgnoreProperties(ignoreUnknown = true)
public class Video {

    @JsonProperty("videoid")
    private String videoId;

    @JsonProperty("userid")
    private String userId;

    @JsonProperty("name")
    private String title;

    private String description;

    private Set<String> tags;

    private String location;

    @JsonProperty("location_type")
    private String locationType;

    @JsonProperty("preview_image_location")
    private String thumbnailUrl;

    @JsonProperty("added_date")
    private Instant submittedAt;

    @JsonProperty("vector")
    private float[] vector;

    @JsonProperty("youtube_id")
    private String youtubeVideoId;

    @JsonProperty("average_rating")
    private String averageRating;

    private String category;

    private String language;

    public String getVideoId() {
        return videoId;
    }

    public void setVideoId(String videoid) {
        this.videoId = videoid;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userid) {
        this.userId = userid;
    }

    public String getTitle() {
        return title;
    }

    public void setName(String title) {
        this.title = title;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public Set<String> getTags() {
        return tags;
    }

    public void setTags(Set<String> tags) {
        this.tags = tags;
    }

    public String getLocation() {
        return location;
    }

    public void setLocation(String location) {
        this.location = location;
    }

    public String getLocationType() {
        return locationType;
    }

    public void setLocationType(String locationType) {
        this.locationType = locationType;
    }

    public String getThumbnailUrl() {
        return thumbnailUrl;
    }

    public void setThumbnailUrl(String thumbnailUrl) {
        this.thumbnailUrl = thumbnailUrl;
    }

    public Instant getSubmittedAt() {
        return submittedAt;
    }

    public void setSubmittedAt(Instant submittedAt) {
        this.submittedAt = submittedAt;
    }

    public float[] getVector() {
        return vector;
    }

    public void setVector(float[] videoVector) {
        this.vector = videoVector;
    }

    public String getYoutubeVideoId() {
        return youtubeVideoId;
    }

    public void setYoutubeVideoId(String youtubeid) {
        this.youtubeVideoId = youtubeid;
    }

    public String getAverageRating() {
        return averageRating;
    }

    public void setAverageRating(String contentRating) {
        this.averageRating = contentRating;
    }

    public String getCategory() {
        return category;
    }

    public void setCategory(String category) {
        this.category = category;
    }

    public String getLanguage() {
        return language;
    }

    public void setLanguage(String language) {
        this.language = language;
    }

    @Override
    public String toString() {
        return "Video{" +
                "videoId='" + videoId + '\'' +
                ", userId='" + userId + '\'' +
                ", title='" + title + '\'' +
                ", description='" + description + '\'' +
                ", tags=" + tags +
                ", location='" + location + '\'' +
                ", locationType='" + locationType + '\'' +
                ", thumbnailUrl='" + thumbnailUrl + '\'' +
                ", submittedAt=" + submittedAt +
                ", youtubeVideoId='" + youtubeVideoId + '\'' +
                ", averageRating='" + averageRating + '\'' +
                ", category='" + category + '\'' +
                ", language='" + language + '\'' +
                '}';
    }
}
