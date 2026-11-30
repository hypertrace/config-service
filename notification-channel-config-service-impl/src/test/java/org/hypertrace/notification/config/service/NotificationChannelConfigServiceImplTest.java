package org.hypertrace.notification.config.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import com.google.protobuf.Timestamp;
import com.google.protobuf.Value;
import com.google.protobuf.util.JsonFormat;
import com.typesafe.config.Config;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Objects;
import org.hypertrace.config.proto.converter.ConfigProtoConverter;
import org.hypertrace.config.service.change.event.api.ConfigChangeEventGenerator;
import org.hypertrace.config.service.test.MockGenericConfigService;
import org.hypertrace.notification.config.service.v1.CreateNotificationChannelRequest;
import org.hypertrace.notification.config.service.v1.DeleteNotificationChannelRequest;
import org.hypertrace.notification.config.service.v1.EmailChannelConfig;
import org.hypertrace.notification.config.service.v1.GetAllNotificationChannelsRequest;
import org.hypertrace.notification.config.service.v1.GetAllNotificationChannelsResponse;
import org.hypertrace.notification.config.service.v1.GetNotificationChannelRequest;
import org.hypertrace.notification.config.service.v1.NotificationChannel;
import org.hypertrace.notification.config.service.v1.NotificationChannelConfigServiceGrpc;
import org.hypertrace.notification.config.service.v1.NotificationChannelDetails;
import org.hypertrace.notification.config.service.v1.NotificationChannelMutableData;
import org.hypertrace.notification.config.service.v1.UpdateNotificationChannelRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class NotificationChannelConfigServiceImplTest {

  private static final Instant CREATED_AT = Instant.parse("2024-03-01T10:15:30Z");
  private static final Instant UPDATED_AT = Instant.parse("2024-06-20T08:00:00Z");

  MockGenericConfigService mockGenericConfigService;
  NotificationChannelConfigServiceGrpc.NotificationChannelConfigServiceBlockingStub channelStub;
  MutableClock clock;

  @BeforeEach
  void beforeEach() {
    clock = new MutableClock(CREATED_AT);
    mockGenericConfigService =
        new MockGenericConfigService()
            .withClock(clock)
            .mockUpsert()
            .mockGet()
            .mockGetAll()
            .mockDelete();
    ConfigChangeEventGenerator configChangeEventGenerator = mock(ConfigChangeEventGenerator.class);
    mockGenericConfigService
        .addService(
            new NotificationChannelConfigServiceImpl(
                mockGenericConfigService.channel(), mock(Config.class), configChangeEventGenerator))
        .start();

    channelStub =
        NotificationChannelConfigServiceGrpc.newBlockingStub(mockGenericConfigService.channel());
  }

  @Test
  void testProtoChanges() throws IOException {
    String notificationChannelFileName =
        Objects.requireNonNull(
                Thread.currentThread()
                    .getContextClassLoader()
                    .getResource("sample_notification_channel.json"))
            .getPath();
    String notificationChannelInJson =
        new String(Files.readAllBytes(new File(notificationChannelFileName).toPath()));

    Value.Builder valueBuilder = Value.newBuilder();
    JsonFormat.parser().merge(notificationChannelInJson, valueBuilder);
    NotificationChannel.Builder builder = NotificationChannel.newBuilder();
    ConfigProtoConverter.mergeFromValue(valueBuilder.build(), builder);
    NotificationChannel channel = builder.build();

    assertEquals("ca793999-1ecd-4d8d-abf6-492ecd161350", channel.getId());
  }

  @Test
  void createReadUpdateDeleteNotificationChannels() {
    NotificationChannelMutableData notificationChannelMutableData1 =
        getNotificationChannelMutableData("channel1");
    NotificationChannelMutableData notificationChannelMutableData2 =
        getNotificationChannelMutableData("channel2");
    NotificationChannel notificationChannel1 =
        channelStub
            .createNotificationChannel(
                CreateNotificationChannelRequest.newBuilder()
                    .setNotificationChannelMutableData(notificationChannelMutableData1)
                    .build())
            .getNotificationChannel();
    assertEquals(
        getNotificationChannel(notificationChannelMutableData1, notificationChannel1.getId()),
        notificationChannel1);

    NotificationChannel notificationChannel2 =
        channelStub
            .createNotificationChannel(
                CreateNotificationChannelRequest.newBuilder()
                    .setNotificationChannelMutableData(notificationChannelMutableData2)
                    .build())
            .getNotificationChannel();

    assertEquals(
        notificationChannel1,
        channelStub
            .getNotificationChannel(
                GetNotificationChannelRequest.newBuilder()
                    .setNotificationChannelId(notificationChannel1.getId())
                    .build())
            .getNotificationChannel());
    assertEquals(
        notificationChannel2,
        channelStub
            .getNotificationChannel(
                GetNotificationChannelRequest.newBuilder()
                    .setNotificationChannelId(notificationChannel2.getId())
                    .build())
            .getNotificationChannel());

    assertEquals(
        List.of(notificationChannel2, notificationChannel1),
        channelStub
            .getAllNotificationChannels(GetAllNotificationChannelsRequest.getDefaultInstance())
            .getNotificationChannelsList());

    NotificationChannel channelToUpdate =
        notificationChannel1.toBuilder()
            .setNotificationChannelMutableData(
                notificationChannel1.getNotificationChannelMutableData().toBuilder()
                    .setChannelName("Channel1a"))
            .build();
    NotificationChannel updatedChannel =
        channelStub
            .updateNotificationChannel(
                UpdateNotificationChannelRequest.newBuilder()
                    .setNotificationChannelMutableData(
                        channelToUpdate.getNotificationChannelMutableData())
                    .setId(channelToUpdate.getId())
                    .build())
            .getNotificationChannel();
    assertEquals(channelToUpdate, updatedChannel);

    assertEquals(
        List.of(notificationChannel2, updatedChannel),
        channelStub
            .getAllNotificationChannels(GetAllNotificationChannelsRequest.getDefaultInstance())
            .getNotificationChannelsList());

    channelStub.deleteNotificationChannel(
        DeleteNotificationChannelRequest.newBuilder()
            .setNotificationChannelId(notificationChannel2.getId())
            .build());
    assertEquals(
        List.of(updatedChannel),
        channelStub
            .getAllNotificationChannels(GetAllNotificationChannelsRequest.getDefaultInstance())
            .getNotificationChannelsList());
  }

  @Test
  void createAndUpdateResponsesExposeAuditTimestamps() {
    NotificationChannelDetails created =
        channelStub
            .createNotificationChannel(
                CreateNotificationChannelRequest.newBuilder()
                    .setNotificationChannelMutableData(
                        getNotificationChannelMutableData("channel1"))
                    .build())
            .getNotificationChannelDetails();

    assertEquals(toProtoTimestamp(CREATED_AT), created.getMetadata().getCreationTimestamp());
    assertEquals(toProtoTimestamp(CREATED_AT), created.getMetadata().getLastUpdatedTimestamp());

    clock.setInstant(UPDATED_AT);
    NotificationChannelDetails updated =
        channelStub
            .updateNotificationChannel(
                UpdateNotificationChannelRequest.newBuilder()
                    .setId(created.getNotificationChannel().getId())
                    .setNotificationChannelMutableData(
                        getNotificationChannelMutableData("channel1-renamed"))
                    .build())
            .getNotificationChannelDetails();

    // Creation time must survive an edit, otherwise sorting by created date is meaningless.
    assertEquals(toProtoTimestamp(CREATED_AT), updated.getMetadata().getCreationTimestamp());
    assertEquals(toProtoTimestamp(UPDATED_AT), updated.getMetadata().getLastUpdatedTimestamp());
  }

  @Test
  void getAllExposesAuditTimestampsAndKeepsLegacyChannelList() {
    NotificationChannel channel =
        channelStub
            .createNotificationChannel(
                CreateNotificationChannelRequest.newBuilder()
                    .setNotificationChannelMutableData(
                        getNotificationChannelMutableData("channel1"))
                    .build())
            .getNotificationChannel();

    clock.setInstant(UPDATED_AT);
    channelStub.updateNotificationChannel(
        UpdateNotificationChannelRequest.newBuilder()
            .setId(channel.getId())
            .setNotificationChannelMutableData(getNotificationChannelMutableData("channel1a"))
            .build());

    GetAllNotificationChannelsResponse response =
        channelStub.getAllNotificationChannels(
            GetAllNotificationChannelsRequest.getDefaultInstance());

    assertEquals(1, response.getNotificationChannelDetailsCount());
    NotificationChannelDetails details = response.getNotificationChannelDetails(0);
    assertEquals(toProtoTimestamp(CREATED_AT), details.getMetadata().getCreationTimestamp());
    assertEquals(toProtoTimestamp(UPDATED_AT), details.getMetadata().getLastUpdatedTimestamp());

    // The pre-existing flat list must keep working for clients that have not migrated.
    assertEquals(List.of(details.getNotificationChannel()), response.getNotificationChannelsList());
  }

  @Test
  void metadataFieldsAreLeftUnsetWhenStoreReportsNoTimestamps() {
    // The generic config mock does not return timestamps on the single-get path, which mirrors
    // a stored config predating timestamp tracking. The fields must be absent rather than epoch 0.
    String channelId =
        channelStub
            .createNotificationChannel(
                CreateNotificationChannelRequest.newBuilder()
                    .setNotificationChannelMutableData(
                        getNotificationChannelMutableData("channel1"))
                    .build())
            .getNotificationChannel()
            .getId();

    NotificationChannelDetails details =
        channelStub
            .getNotificationChannel(
                GetNotificationChannelRequest.newBuilder()
                    .setNotificationChannelId(channelId)
                    .build())
            .getNotificationChannelDetails();

    assertEquals(channelId, details.getNotificationChannel().getId());
    assertFalse(details.getMetadata().hasCreationTimestamp());
    assertFalse(details.getMetadata().hasLastUpdatedTimestamp());
    assertTrue(details.hasMetadata());
  }

  private static Timestamp toProtoTimestamp(Instant instant) {
    return Timestamp.newBuilder()
        .setSeconds(instant.getEpochSecond())
        .setNanos(instant.getNano())
        .build();
  }

  private NotificationChannelMutableData getNotificationChannelMutableData(String name) {
    return NotificationChannelMutableData.newBuilder()
        .setChannelName(name)
        .addEmailChannelConfig(EmailChannelConfig.newBuilder().setAddress("localhost"))
        .build();
  }

  private NotificationChannel getNotificationChannel(
      NotificationChannelMutableData notificationChannelMutableData, String id) {
    NotificationChannel.Builder builder =
        NotificationChannel.newBuilder()
            .setId(id)
            .setNotificationChannelMutableData(notificationChannelMutableData);
    return builder.build();
  }

  /** Lets a test advance time so create and update land on distinct, predictable timestamps. */
  private static final class MutableClock extends Clock {
    private Instant instant;

    private MutableClock(Instant instant) {
      this.instant = instant;
    }

    void setInstant(Instant instant) {
      this.instant = instant;
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return instant;
    }
  }
}
