package killrvideo.kafka.models;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Set;

public class Video {

    @JsonProperty("videoid")
    private String videoid;

    @JsonProperty("userid")
    private String userid;

    @JsonProperty("name")
    private String name;

    private String description;

    private Set<String> tags;

    private String location;

    private String locationType;

    @JsonProperty("preview_image_location")
    private String previewImageLocation;

    @JsonProperty("added_date")
    private Instant addedDate;

    @JsonProperty("$vector")
    private float[] videoVector;

    @JsonProperty("youtube_id")
    private String youtubeid;

    @JsonProperty("content_rating")
    private String contentRating;

    private String category;

    private String language;

    private VideoPlayback stats;

    private VideoRatings ratings;

    public String getVideoid() {
        return videoid;
    }

    public void setVideoid(String videoid) {
        this.videoid = videoid;
    }

    public String getUserid() {
        return userid;
    }

    public void setUserid(String userid) {
        this.userid = userid;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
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

    public String getPreviewImageLocation() {
        return previewImageLocation;
    }

    public void setPreviewImageLocation(String previewImageLocation) {
        this.previewImageLocation = previewImageLocation;
    }

    public Instant getAddedDate() {
        return addedDate;
    }

    public void setAddedDate(Instant addedDate) {
        this.addedDate = addedDate;
    }

    public float[] getVideoVector() {
        return videoVector;
    }

    public void setVideoVector(float[] videoVector) {
        this.videoVector = videoVector;
    }

    public String getYoutubeid() {
        return youtubeid;
    }

    public void setYoutubeid(String youtubeid) {
        this.youtubeid = youtubeid;
    }

    public String getContentRating() {
        return contentRating;
    }

    public void setContentRating(String contentRating) {
        this.contentRating = contentRating;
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

    public VideoPlayback getStats() {
        return stats;
    }

    public void setStats(VideoPlayback stats) {
        this.stats = stats;
    }

    public VideoRatings getRatings() {
        return ratings;
    }

    public void setRatings(VideoRatings ratings) {
        this.ratings = ratings;
    }
}
