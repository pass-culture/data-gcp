**firebase_screen**: The name of the screen where the event occurred, providing context for the event.

**user_location_type**: Location mode of the app when the event was sent (Firebase default event parameter `locationType`, set by the app whenever the user changes mode): 'UserGeolocation' = the device position (« Utiliser ma position actuelle » in the location modal), 'UserSpecificLocation' = a place chosen by the user (« Choisir une zone géographique »), 'undefined' (a string) = no location, the whole country (« France entière »). On 'UserSetLocation', the mode the user has just validated in the modal. It says which mode is in use, not whether the location permission is granted, and nothing about the precision of the position. NULL only on rare events sent without the parameter.

**booking_cancellation_step**: The step in the booking cancellation process, if applicable.

**onboarding_user_selected_age**: The age selected by the user during onboarding.
